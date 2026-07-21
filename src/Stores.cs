using Microsoft.EntityFrameworkCore;
using Bedrock;
using Ferry.Data;

namespace Ferry;

public sealed class InMemoryFerryStore(ITenantContext tenant) : IFerryStore
{
    private readonly Lock _gate = new();
    private readonly Dictionary<Guid, FerryJob> _jobs = [];
    private bool Visible(FerryJob j) => tenant.IsSystem || j.TenantId == tenant.TenantId;

    public Task AddAsync(FerryJob job, CancellationToken ct) { lock (_gate) _jobs[job.Id] = job.Clone(); return Task.CompletedTask; }

    public Task SaveAsync(FerryJob job, CancellationToken ct)
    {
        lock (_gate)
        {
            if (!_jobs.TryGetValue(job.Id, out var stored) || !Visible(stored)) throw new FerryJobNotFoundException(job.Id);
            if (stored.Rev != job.Rev) throw new FerryConflictException($"Job {job.Id} was modified concurrently.");
            job.Rev++;
            _jobs[job.Id] = job.Clone();
        }
        return Task.CompletedTask;
    }

    public Task<FerryJob?> GetAsync(Guid id, CancellationToken ct) { lock (_gate) return Task.FromResult(_jobs.TryGetValue(id, out var j) && Visible(j) ? j.Clone() : null); }

    public Task<IReadOnlyList<FerryJob>> ListAsync(FerryKind? kind, FerryStatus? status, int take, CancellationToken ct)
    {
        lock (_gate) return Task.FromResult<IReadOnlyList<FerryJob>>(_jobs.Values.Where(j => Visible(j) && (kind is null || j.Kind == kind) && (status is null || j.Status == status)).OrderByDescending(j => j.CreatedAt).Take(take).Select(j => j.Clone()).ToList());
    }

    public Task<IReadOnlyList<FerryJob>> ListUnfinishedAsync(CancellationToken ct)
    {
        lock (_gate) return Task.FromResult<IReadOnlyList<FerryJob>>(_jobs.Values.Where(j => !j.IsFinished).OrderBy(j => j.CreatedAt).Select(j => j.Clone()).ToList());
    }
}

public sealed class EfFerryStore(IFerryDbFactory dbs) : IFerryStore
{
    public async Task AddAsync(FerryJob job, CancellationToken ct)
    {
        await using var db = dbs.CreateTenant();
        var row = new FerryJobRow(); Fill(row, job);
        db.Jobs.Add(row);
        await db.SaveChangesAsync(ct);
    }

    public async Task SaveAsync(FerryJob job, CancellationToken ct)
    {
        await using var db = dbs.CreateTenant();
        var row = await db.Jobs.FirstOrDefaultAsync(j => j.Id == job.Id, ct) ?? throw new FerryJobNotFoundException(job.Id);
        if (row.Rev != job.Rev) throw new FerryConflictException($"Job {job.Id} was modified concurrently.");
        Fill(row, job); row.Rev = job.Rev + 1;
        try { await db.SaveChangesAsync(ct); }
        catch (DbUpdateConcurrencyException) { throw new FerryConflictException($"Job {job.Id} was modified concurrently."); }
        job.Rev = row.Rev;
    }

    public async Task<FerryJob?> GetAsync(Guid id, CancellationToken ct)
    {
        await using var db = dbs.CreateTenant();
        return (await db.Jobs.AsNoTracking().FirstOrDefaultAsync(j => j.Id == id, ct)) is { } r ? Map(r) : null;
    }

    public async Task<IReadOnlyList<FerryJob>> ListAsync(FerryKind? kind, FerryStatus? status, int take, CancellationToken ct)
    {
        await using var db = dbs.CreateTenant();
        var q = db.Jobs.AsNoTracking();
        if (kind is not null) q = q.Where(j => j.Kind == kind);
        if (status is not null) q = q.Where(j => j.Status == status);
        return (await q.OrderByDescending(j => j.CreatedAt).Take(take).ToListAsync(ct)).Select(Map).ToList();
    }

    public async Task<IReadOnlyList<FerryJob>> ListUnfinishedAsync(CancellationToken ct)
    {
        await using var db = dbs.CreateSystem();
        return (await db.Jobs.AsNoTracking().Where(j => j.Status == FerryStatus.Queued || j.Status == FerryStatus.Running).OrderBy(j => j.CreatedAt).ToListAsync(ct)).Select(Map).ToList();
    }

    private static void Fill(FerryJobRow r, FerryJob j)
    {
        r.Id = j.Id; r.TenantId = j.TenantId; r.Kind = j.Kind; r.Name = j.Name; r.Status = j.Status; r.RequestJson = j.RequestJson;
        r.RowsRead = j.RowsRead; r.RowsSucceeded = j.RowsSucceeded; r.RowsFailed = j.RowsFailed; r.Checkpoint = j.Checkpoint;
        r.OutputFile = j.OutputFile; r.ErrorReportFile = j.ErrorReportFile; r.Error = j.Error; r.RequestedBy = j.RequestedBy;
        r.CreatedAt = j.CreatedAt; r.StartedAt = j.StartedAt; r.UpdatedAt = j.UpdatedAt; r.FinishedAt = j.FinishedAt;
    }

    private static FerryJob Map(FerryJobRow r) => new()
    {
        Id = r.Id, TenantId = r.TenantId, Kind = r.Kind, Name = r.Name, Status = r.Status, RequestJson = r.RequestJson,
        RowsRead = r.RowsRead, RowsSucceeded = r.RowsSucceeded, RowsFailed = r.RowsFailed, Checkpoint = r.Checkpoint,
        OutputFile = r.OutputFile, ErrorReportFile = r.ErrorReportFile, Error = r.Error, RequestedBy = r.RequestedBy,
        CreatedAt = r.CreatedAt, StartedAt = r.StartedAt, UpdatedAt = r.UpdatedAt, FinishedAt = r.FinishedAt, Rev = r.Rev,
    };
}
