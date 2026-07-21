using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Bedrock;
using Mesh;
using Weave;

namespace Ferry;

public sealed class FerryOptions
{
    public const string SectionName = "Ferry";
    /// <summary>Background jobs run at once on this instance.</summary>
    public int MaxConcurrentJobs { get; set; } = 2;
    /// <summary>A Running job untouched this long is presumed orphaned and picked up by recovery.</summary>
    public TimeSpan StaleAfter { get; set; } = TimeSpan.FromMinutes(2);
    /// <summary>Longest a running job goes without saving progress (rows or not), so it isn't mistaken for orphaned.</summary>
    public TimeSpan HeartbeatInterval { get; set; } = TimeSpan.FromSeconds(20);
    public int ExportProgressEvery { get; set; } = 1000;
    public bool RecoverOnStartup { get; set; } = true;
}

internal sealed class FerryOptionsValidator : IValidateOptions<FerryOptions>
{
    public ValidateOptionsResult Validate(string? name, FerryOptions o)
    {
        var errors = new List<string>();
        if (o.MaxConcurrentJobs < 1) errors.Add("MaxConcurrentJobs must be >= 1.");
        if (o.StaleAfter <= o.HeartbeatInterval) errors.Add("StaleAfter must exceed HeartbeatInterval.");
        if (o.ExportProgressEvery < 1) errors.Add("ExportProgressEvery must be >= 1.");
        return errors.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(errors);
    }
}

/// <summary>Collects rejected rows into a CSV (<c>row,error,data</c>) spooled to a temp file, so a huge job's report never sits in memory.</summary>
internal sealed class ErrorReport : IAsyncDisposable
{
    private readonly FileStream _file = new(Path.GetTempFileName(), FileMode.Create, FileAccess.ReadWrite, FileShare.None, 16 * 1024, FileOptions.DeleteOnClose);
    private readonly StreamWriter _w;
    private bool _dirtySincePersist;
    public int Count { get; private set; }

    public ErrorReport(Stream? previous)
    {
        _w = new StreamWriter(_file, new UTF8Encoding(false), 16 * 1024, leaveOpen: true) { NewLine = "\r\n" };
        if (previous is not null) { previous.CopyTo(_file); if (_file.Length > 0) Count = -1; }                         // resume: keep earlier rows (header included)
        else _w.WriteLine("row,error,data");
    }

    public bool HasNew => _dirtySincePersist;

    public void Add(long row, string error, string? data)
    {
        if (Count == -1) Count = 0;
        _w.WriteLine($"{row},{RecordWriters.CsvEscape(error, ',')},{RecordWriters.CsvEscape(data is { Length: > 4096 } ? data[..4096] : data, ',')}");
        Count++; _dirtySincePersist = true;
    }

    public async Task<string> PersistAsync(IFerryFileStore files, string name, CancellationToken ct)
    {
        await _w.FlushAsync(ct);
        _file.Position = 0;
        var fileRef = await files.SaveAsync($"{name}-errors.csv", "text/csv", _file, ct);
        _file.Seek(0, SeekOrigin.End);
        _dirtySincePersist = false;
        return fileRef;
    }

    public async ValueTask DisposeAsync() { await _w.DisposeAsync(); await _file.DisposeAsync(); }
}

internal sealed class FerryEngine(IFerryStore store, IFerryFileStore files, IFerryQueue queue, IFieldMapper mapper, IEnumerable<IImportSink> sinks, IEnumerable<IExportSource> sources,
    ITenantContextAccessor tenants, IServiceProvider sp, IOptions<FerryOptions> options, TimeProvider time, ILogger<FerryEngine> logger) : IFerry
{
    private readonly FerryOptions _o = options.Value;
    private readonly Dictionary<string, IImportSink> _sinks = sinks.ToDictionary(s => s.Name, StringComparer.Ordinal);
    private readonly Dictionary<string, IExportSource> _sources = sources.ToDictionary(s => s.Name, StringComparer.Ordinal);

    // ---- public API ---------------------------------------------------------------------------------------

    public async Task<FerryJob> StartImportAsync(ImportRequest r, CancellationToken ct = default)
    {
        var job = await CreateAsync(FerryKind.Import, r.Name, r, r.RequestedBy, r.Sink, ct);
        await queue.EnqueueAsync(job.TenantId, job.Id, ct);
        return job;
    }

    public async Task<FerryJob> StartExportAsync(ExportRequest r, CancellationToken ct = default)
    {
        var job = await CreateAsync(FerryKind.Export, r.Name, r, r.RequestedBy, r.Source, ct);
        await queue.EnqueueAsync(job.TenantId, job.Id, ct);
        return job;
    }

    public async Task<FerryJob> RunImportAsync(ImportRequest r, CancellationToken ct = default)
        => await ExecuteAsync((await CreateAsync(FerryKind.Import, r.Name, r, r.RequestedBy, r.Sink, ct)).Id, ct);

    public async Task<FerryJob> RunExportAsync(ExportRequest r, CancellationToken ct = default)
        => await ExecuteAsync((await CreateAsync(FerryKind.Export, r.Name, r, r.RequestedBy, r.Source, ct)).Id, ct);

    public async Task<FerryJob> GetAsync(Guid id, CancellationToken ct = default) => await store.GetAsync(id, ct) ?? throw new FerryJobNotFoundException(id);

    public Task<IReadOnlyList<FerryJob>> ListAsync(FerryKind? kind = null, FerryStatus? status = null, int take = 50, CancellationToken ct = default)
        => store.ListAsync(kind, status, Math.Clamp(take, 1, 500), ct);

    public async Task<FerryJob> CancelAsync(Guid id, CancellationToken ct = default)
    {
        for (var attempt = 0; ; attempt++)
        {
            var job = await GetAsync(id, ct);
            if (job.IsFinished) throw new FerryConflictException($"Job {id} already finished ({job.Status}).");
            job.Status = FerryStatus.Cancelled; job.FinishedAt = job.UpdatedAt = time.GetUtcNow();
            try { await store.SaveAsync(job, ct); return job; }
            catch (FerryConflictException) when (attempt < 5) { /* the runner saved progress meanwhile: retry on the fresh revision */ }
        }
    }

    public async Task<FerryJob> ResumeAsync(Guid id, CancellationToken ct = default)
    {
        var job = await GetAsync(id, ct);
        if (job.Status is FerryStatus.Succeeded or FerryStatus.SucceededWithErrors) throw new FerryConflictException($"Job {id} already completed.");
        if (job.Kind != FerryKind.Import) throw new FerryConflictException("Only imports can be resumed; re-run the export instead.");
        return await ExecuteAsync(id, ct, force: true);
    }

    public async Task<Stream?> OpenErrorReportAsync(Guid id, CancellationToken ct = default)
        => (await GetAsync(id, ct)).ErrorReportFile is { } f ? await files.OpenReadAsync(f, ct) : null;

    public async Task<Stream?> OpenOutputAsync(Guid id, CancellationToken ct = default)
        => (await GetAsync(id, ct)).OutputFile is { } f ? await files.OpenReadAsync(f, ct) : null;

    // ---- creation -------------------------------------------------------------------------------------------

    private async Task<FerryJob> CreateAsync(FerryKind kind, string name, object request, string? by, string target, CancellationToken ct)
    {
        var tenantId = tenants.RequireTenantId();
        if (string.IsNullOrWhiteSpace(name)) throw new FerryException("A job name is required.");
        if (kind == FerryKind.Import && !_sinks.ContainsKey(target)) throw new FerryException($"No import sink named '{target}' is registered.");
        if (kind == FerryKind.Export && !_sources.ContainsKey(target)) throw new FerryException($"No export source named '{target}' is registered.");
        if (request is ImportRequest { BatchSize: < 1 or > 10_000 }) throw new FerryException("BatchSize must be 1-10000.");

        var now = time.GetUtcNow();
        var job = new FerryJob
        {
            Id = Guid.NewGuid(), TenantId = tenantId, Kind = kind, Name = name, Status = FerryStatus.Queued, RequestedBy = by, CreatedAt = now, UpdatedAt = now,
            RequestJson = JsonSerializer.Serialize(request, request.GetType(), FerryJson.Options),
        };
        await store.AddAsync(job, ct);
        return job;
    }

    // ---- execution (used inline and by the worker, in the job's tenant) --------------------------------------

    /// <summary>Claims and runs a job. Returns the final state; returns the stored state untouched when another runner owns it or it was cancelled.</summary>
    public async Task<FerryJob> ExecuteAsync(Guid id, CancellationToken ct, bool force = false)
    {
        var job = await GetAsync(id, ct);
        if (job.IsFinished && !force) return job;
        // a Running job with a recent heartbeat belongs to a live runner; only an explicit resume may take it over
        if (!force && job.Status == FerryStatus.Running && (job.UpdatedAt ?? job.CreatedAt) > time.GetUtcNow() - _o.StaleAfter) return job;

        job.Status = FerryStatus.Running; job.StartedAt ??= time.GetUtcNow(); job.UpdatedAt = time.GetUtcNow(); job.FinishedAt = null; job.Error = null;
        try { await store.SaveAsync(job, ct); }
        catch (FerryConflictException) { return await GetAsync(id, ct); }          // another instance claimed it first

        try
        {
            if (job.Kind == FerryKind.Import) await RunImportCoreAsync(job, JsonSerializer.Deserialize<ImportRequest>(job.RequestJson, FerryJson.Options)!, ct);
            else await RunExportCoreAsync(job, JsonSerializer.Deserialize<ExportRequest>(job.RequestJson, FerryJson.Options)!, ct);
        }
        catch (OwnershipLostException) { logger.LogInformation("Ferry job {Job} was cancelled or taken over; stopping", id); return await GetAsync(id, CancellationToken.None); }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { throw; }   // host shutdown: stays Running for recovery
        catch (Exception ex)
        {
            logger.LogError(ex, "Ferry job {Job} failed", id);
            await FinishAsync(job, FerryStatus.Failed, ex is FerryException ? ex.Message : $"{ex.GetType().Name}: {ex.Message}");
        }
        return await GetAsync(id, CancellationToken.None);
    }

    private sealed class OwnershipLostException : Exception;

    /// <summary>Saves progress. If someone else changed the job (cancel, takeover) the run stops.</summary>
    private async Task SaveProgressAsync(FerryJob job, CancellationToken ct)
    {
        job.UpdatedAt = time.GetUtcNow();
        try { await store.SaveAsync(job, ct); }
        catch (FerryConflictException) { throw new OwnershipLostException(); }
    }

    private async Task FinishAsync(FerryJob job, FerryStatus status, string? error)
    {
        job.Status = status; job.Error = error; job.FinishedAt = job.UpdatedAt = time.GetUtcNow();
        try { await store.SaveAsync(job, CancellationToken.None); }
        catch (FerryConflictException) { return; }        // cancelled meanwhile: keep that state
        if (sp.GetService<IEventBus>() is { } bus)
        {
            try { await bus.PublishAsync(new FerryJobFinished(job.Id, job.Kind, job.Name, status, job.RowsSucceeded, job.RowsFailed), new PublishOptions { TenantId = job.TenantId, CorrelationId = job.Id.ToString() }); }
            catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogWarning(ex, "Publishing ferry.job-finished failed"); }
        }
    }

    private async Task RunImportCoreAsync(FerryJob job, ImportRequest req, CancellationToken ct)
    {
        var sink = _sinks.TryGetValue(req.Sink, out var s) ? s : throw new FerryException($"No import sink named '{req.Sink}' is registered.");
        await using var input = await files.OpenReadAsync(req.InputFile, ct) ?? throw new FerryException("The input file was not found.");
        await using var previous = job.ErrorReportFile is { } prevRef ? await files.OpenReadAsync(prevRef, ct) : null;
        await using var report = new ErrorReport(previous);
        var ctx = new ImportContext(job.Id, job.TenantId, job.Name);

        var batch = new List<ImportRow>(req.BatchSize);
        long lastRow = job.Checkpoint;
        var lastSave = time.GetUtcNow();
        var tooMany = false;

        async Task FlushAsync()
        {
            if (batch.Count > 0)
            {
                IReadOnlyList<RowError> rejected;
                try { rejected = await sink.WriteAsync(batch, ctx, ct); }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    logger.LogWarning(ex, "Sink {Sink} failed for a batch of {Count} rows", sink.Name, batch.Count);
                    rejected = [.. batch.Select(b => new RowError(b.RowNumber, $"The batch failed: {ex.Message}"))];
                }
                var byRow = batch.ToDictionary(b => b.RowNumber);
                foreach (var e in rejected) report.Add(e.RowNumber, e.Error, byRow.TryGetValue(e.RowNumber, out var row) ? row.Data.ToJsonString() : null);
                job.RowsFailed += rejected.Select(e => e.RowNumber).Distinct().Count();
                job.RowsSucceeded += batch.Count - rejected.Select(e => e.RowNumber).Distinct().Count(r => byRow.ContainsKey(r));
                batch.Clear();
            }
            // rejected rows must be durable before the checkpoint moves past them
            if (report.HasNew)
            {
                var old = job.ErrorReportFile;
                job.ErrorReportFile = await report.PersistAsync(files, job.Name, ct);
                if (old is not null) await files.DeleteAsync(old, CancellationToken.None);
            }
            job.Checkpoint = lastRow;
            await SaveProgressAsync(job, ct);
            lastSave = time.GetUtcNow();
        }

        await foreach (var rec in RecordReaders.Read(req.Format, input, req.Csv, ct))
        {
            if (rec.RowNumber <= job.Checkpoint) continue;                            // resumed: already handled
            lastRow = rec.RowNumber; job.RowsRead++;

            if (rec.ParseError is not null || rec.Data is null) { job.RowsFailed++; report.Add(rec.RowNumber, rec.ParseError ?? "Unreadable record.", rec.Raw); }
            else if (req.Mapping is not null)
            {
                var mapped = mapper.Map(req.Mapping, rec.Data);
                if (!mapped.Success) { job.RowsFailed++; report.Add(rec.RowNumber, string.Join("; ", mapped.Issues.Where(i => i.Severity == IssueSeverity.Error).Select(i => $"{i.Target}: {i.Message}")), rec.Data.ToJsonString()); }
                else batch.Add(new ImportRow(rec.RowNumber, mapped.Target));
            }
            else batch.Add(new ImportRow(rec.RowNumber, rec.Data));

            if (req.MaxErrors > 0 && job.RowsFailed >= req.MaxErrors) { tooMany = true; break; }
            if (batch.Count >= req.BatchSize || time.GetUtcNow() - lastSave >= _o.HeartbeatInterval) await FlushAsync();
        }
        await FlushAsync();

        if (tooMany) await FinishAsync(job, FerryStatus.Failed, $"Stopped after {job.RowsFailed} rejected rows (limit {req.MaxErrors}). Fix the file and resume, or start a new import.");
        else await FinishAsync(job, job.RowsFailed > 0 ? FerryStatus.SucceededWithErrors : FerryStatus.Succeeded, null);
    }

    private async Task RunExportCoreAsync(FerryJob job, ExportRequest req, CancellationToken ct)
    {
        var source = _sources.TryGetValue(req.Source, out var s) ? s : throw new FerryException($"No export source named '{req.Source}' is registered.");
        var columns = req.Columns ?? req.Mapping?.Fields.Select(f => f.Target).ToList();
        var (ext, contentType) = req.Format switch { DataFormat.Csv => ("csv", "text/csv"), DataFormat.JsonLines => ("jsonl", "application/x-ndjson"), _ => ("json", "application/json") };

        await using var report = new ErrorReport(null);
        await using var temp = new FileStream(Path.GetTempFileName(), FileMode.Create, FileAccess.ReadWrite, FileShare.None, 16 * 1024, FileOptions.DeleteOnClose);
        await using (var writer = RecordWriters.Create(req.Format, temp, req.Csv, columns))
        {
            var sinceSave = 0; var lastSave = time.GetUtcNow(); long n = 0;
            await foreach (var row in source.ReadAsync(new ExportContext(job.Id, job.TenantId, req.Query), ct))
            {
                n++; job.RowsRead++;
                var outRow = row;
                if (req.Mapping is not null)
                {
                    var mapped = mapper.Map(req.Mapping, row);
                    if (!mapped.Success) { job.RowsFailed++; report.Add(n, string.Join("; ", mapped.Issues.Where(i => i.Severity == IssueSeverity.Error).Select(i => $"{i.Target}: {i.Message}")), row.ToJsonString()); continue; }
                    outRow = mapped.Target;
                }
                await writer.WriteAsync(outRow, ct);
                job.RowsSucceeded++;
                if (++sinceSave >= _o.ExportProgressEvery || time.GetUtcNow() - lastSave >= _o.HeartbeatInterval) { sinceSave = 0; await SaveProgressAsync(job, ct); lastSave = time.GetUtcNow(); }
            }
            await writer.CompleteAsync(ct);
        }

        temp.Position = 0;
        job.OutputFile = await files.SaveAsync(req.FileName ?? $"{req.Name}.{ext}", contentType, temp, ct);
        if (report.Count > 0) job.ErrorReportFile = await report.PersistAsync(files, job.Name, ct);
        await FinishAsync(job, job.RowsFailed > 0 ? FerryStatus.SucceededWithErrors : FerryStatus.Succeeded, null);
    }

    /// <summary>Picks up jobs an instance left Queued or Running. Fresh Running jobs (recent heartbeat) belong to a live runner and are left alone.</summary>
    public async Task<int> RecoverAsync(CancellationToken ct)
    {
        var cutoff = time.GetUtcNow() - _o.StaleAfter;
        var n = 0;
        foreach (var j in await store.ListUnfinishedAsync(ct))
        {
            if (j.Status == FerryStatus.Running && (j.UpdatedAt ?? j.CreatedAt) > cutoff) continue;
            if (j.Status == FerryStatus.Queued && j.CreatedAt > cutoff) continue;     // just created; its own instance is about to run it
            await queue.EnqueueAsync(j.TenantId, j.Id, ct);
            n++;
        }
        return n;
    }
}
