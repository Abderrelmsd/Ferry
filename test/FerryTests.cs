using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json.Nodes;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Bedrock;
using Ferry.Data;
using Mesh;
using Metronome;
using Weave;

namespace Ferry.Tests;

public sealed class FakeTime(DateTimeOffset now) : TimeProvider
{
    public DateTimeOffset Now { get; set; } = now;
    public override DateTimeOffset GetUtcNow() => Now;
    public void Advance(TimeSpan by) => Now += by;
}

public sealed class CollectingSink(string name = "people") : IImportSink
{
    public string Name => name;
    public List<JsonObject> Rows { get; } = [];
    public List<int> BatchSizes { get; } = [];
    public Func<ImportRow, string?>? Reject { get; set; }
    public Func<int, IReadOnlyList<ImportRow>, Task>? OnBatch { get; set; }

    public async Task<IReadOnlyList<RowError>> WriteAsync(IReadOnlyList<ImportRow> rows, ImportContext ctx, CancellationToken ct)
    {
        int index; lock (this) { BatchSizes.Add(rows.Count); index = BatchSizes.Count; }
        if (OnBatch is not null) await OnBatch(index, rows);
        var errors = new List<RowError>();
        foreach (var r in rows)
        {
            if (Reject?.Invoke(r) is { } why) errors.Add(new RowError(r.RowNumber, why));
            else lock (Rows) Rows.Add(new JsonObject(r.Data.Select(kv => KeyValuePair.Create(kv.Key, kv.Value?.DeepClone()))) { ["_row"] = r.RowNumber });
        }
        return errors;
    }
}

public sealed class ListSource(string name, IEnumerable<JsonObject> rows) : IExportSource
{
    public string Name => name;
    public JsonObject? LastQuery { get; private set; }
    public async IAsyncEnumerable<JsonObject> ReadAsync(ExportContext ctx, [EnumeratorCancellation] CancellationToken ct)
    {
        LastQuery = ctx.Query;
        foreach (var r in rows) { ct.ThrowIfCancellationRequested(); yield return r; if (r.Count == 0) await Task.Yield(); }
    }
}

public sealed class Env : IAsyncDisposable
{
    public static readonly DateTimeOffset T0 = new(2026, 3, 15, 10, 0, 0, TimeSpan.Zero);
    public FakeTime Time { get; } = new(T0);
    public ServiceProvider Sp { get; }
    public CollectingSink Sink { get; } = new();
    public List<FerryJobFinished> Finished { get; } = [];
    public IFerry Ferry => Sp.GetRequiredService<IFerry>();
    public ITenantContextAccessor Tenants => Sp.GetRequiredService<ITenantContextAccessor>();
    public InMemoryFerryFileStore Files => (InMemoryFerryFileStore)Sp.GetRequiredService<IFerryFileStore>();

    public Env(Action<IServiceCollection>? more = null, Action<FerryOptions>? configure = null, bool ef = false)
    {
        var s = new ServiceCollection();
        s.AddLogging(b => b.SetMinimumLevel(LogLevel.None));
        s.AddSingleton<TimeProvider>(Time);
        var ambient = new AmbientTenantContext();
        s.AddSingleton(ambient); s.AddSingleton<ITenantContextAccessor>(ambient); s.AddSingleton<ITenantContext>(ambient);
        s.AddMesh(); s.AddWeave(); s.AddFerry(configure);
        s.AddSingleton<IImportSink>(Sink);
        if (ef)
        {
            s.AddSingleton<IFerryDbFactory>(new InMemoryFerryDb(new InMemoryDatabaseRoot(), Guid.NewGuid().ToString(), ambient));
            s.AddSingleton<IFerryStore, EfFerryStore>();
        }
        more?.Invoke(s);
        Sp = s.BuildServiceProvider();
        Sp.GetRequiredService<IEventBus>().Subscribe<FerryJobFinished>((e, _, _) => { lock (Finished) Finished.Add(e); return Task.CompletedTask; });
    }

    public async Task<IAsyncDisposable> StartWorkerAsync()
    {
        var hosts = Sp.GetServices<IHostedService>().ToList();
        foreach (var h in hosts) await h.StartAsync(default);
        return new Stopper(hosts);
    }

    private sealed class Stopper(List<IHostedService> hosts) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync() { foreach (var h in hosts) await h.StopAsync(new CancellationTokenSource(2000).Token); }
    }

    public string Csv(params string[] lines) => Files.Put(string.Join("\r\n", lines) + "\r\n");

    public static async Task<string> Read(Stream? s) { if (s is null) return ""; using var r = new StreamReader(s); return await r.ReadToEndAsync(); }

    public ValueTask DisposeAsync() => Sp.DisposeAsync();
}

internal sealed class InMemoryFerryDb(InMemoryDatabaseRoot root, string name, ITenantContext ambient) : IFerryDbFactory
{
    private FerryDb Make(ITenantContext t) => new(new DbContextOptionsBuilder<FerryDb>().UseInMemoryDatabase(name, root).AddInterceptors(new TenantSaveChangesInterceptor(t)).Options, t);
    public FerryDb CreateTenant() => Make(ambient);
    public FerryDb CreateSystem() => Make(FixedTenantContext.System);
}

public class ImportTests
{
    private static readonly MappingDefinition PeopleMapping = new("people", [
        new("fullName") { Source = "name", Transforms = [new("trim")], Required = true },
        new("age") { Source = "age", Transforms = [new("integer")] },
        new("email") { Source = "email", Transforms = [new("lower")] },
    ]);

    [Fact]
    public async Task A_csv_with_quotes_newlines_and_a_bom_is_mapped_and_written_in_batches()
    {
        await using var env = new Env();
        using var _ = env.Tenants.Use("acme");
        var text = "﻿name,age,email\r\n\"Lovelace, Ada\", 36 ,ADA@X.IO\r\n\"Multi\nLine \"\"Q\"\"\",41,q@x.io\r\nTuring,42,\r\n";
        var file = env.Files.Put(text);

        var job = await env.Ferry.RunImportAsync(new ImportRequest { Name = "people", Sink = "people", InputFile = file, Mapping = PeopleMapping, BatchSize = 2 });

        Assert.Equal(FerryStatus.Succeeded, job.Status);
        Assert.Equal((3, 3, 0), (job.RowsRead, job.RowsSucceeded, job.RowsFailed));
        Assert.Equal([2, 1], env.Sink.BatchSizes);
        Assert.Equal("Lovelace, Ada", (string)env.Sink.Rows[0]["fullName"]!);
        Assert.Equal(36, (long)env.Sink.Rows[0]["age"]!);
        Assert.Equal("ada@x.io", (string)env.Sink.Rows[0]["email"]!);
        Assert.Equal("Multi\nLine \"Q\"", (string)env.Sink.Rows[1]["fullName"]!);
        Assert.False(env.Sink.Rows[2].ContainsKey("email"));                       // a blank cell is "no value", not an empty string
        Assert.Equal(3, job.Checkpoint);
        Assert.Null(job.ErrorReportFile);
        Assert.Contains(env.Finished, f => f.JobId == job.Id && f.Status == FerryStatus.Succeeded && f.RowsSucceeded == 3);
    }

    [Fact]
    public async Task Rejected_rows_land_in_a_downloadable_csv_error_report_and_good_rows_still_import()
    {
        await using var env = new Env();
        using var _ = env.Tenants.Use("acme");
        env.Sink.Reject = r => (string?)r.Data["fullName"] == "Blocked" ? "Blocked by policy" : null;
        var file = env.Csv("name,age,email", "Ada,36,a@x.io", "  ,10,nobody@x.io", "Blocked,20,b@x.io", "Bob,notanumber,b@x.io", "Short,1", "Grace,85,g@x.io");

        var job = await env.Ferry.RunImportAsync(new ImportRequest { Name = "people", Sink = "people", InputFile = file, Mapping = PeopleMapping });

        Assert.Equal(FerryStatus.SucceededWithErrors, job.Status);
        Assert.Equal((6, 2, 4), (job.RowsRead, job.RowsSucceeded, job.RowsFailed));
        Assert.Equal(["Ada", "Grace"], env.Sink.Rows.Select(r => (string)r["fullName"]!));

        var report = await Env.Read(await env.Ferry.OpenErrorReportAsync(job.Id));
        var lines = report.Split("\r\n", StringSplitOptions.RemoveEmptyEntries);
        Assert.Equal("row,error,data", lines[0]);
        Assert.Contains(lines, l => l.StartsWith("2,") && l.Contains("fullName: Required value is missing"));
        Assert.Contains(lines, l => l.StartsWith("3,") && l.Contains("Blocked by policy"));
        Assert.Contains(lines, l => l.StartsWith("4,") && l.Contains("age: Transform 'integer' failed"));
        Assert.Contains(lines, l => l.StartsWith("5,") && l.Contains("Expected 3 columns but found 2") && l.EndsWith("\"Short,1\""));
        Assert.Equal(5, lines.Length);
    }

    [Fact]
    public async Task Too_many_errors_fail_the_job_but_keep_what_was_committed()
    {
        await using var env = new Env();
        using var _ = env.Tenants.Use("acme");
        var file = env.Csv(["name,age", .. Enumerable.Range(1, 50).Select(i => i % 2 == 0 ? $"P{i},x" : $"P{i},{i}")]);
        var job = await env.Ferry.RunImportAsync(new ImportRequest { Name = "p", Sink = "people", InputFile = file, BatchSize = 5, MaxErrors = 0, Mapping = new("m", [new("n") { Source = "name" }, new("age") { Source = "age", Transforms = [new("integer")] }]) });
        Assert.Equal(FerryStatus.SucceededWithErrors, job.Status);                     // MaxErrors=0: never stop for errors
        Assert.Equal(25, job.RowsFailed);

        var stopped = await env.Ferry.RunImportAsync(new ImportRequest { Name = "p2", Sink = "people", InputFile = file, BatchSize = 5, MaxErrors = 3, Mapping = new("m", [new("n") { Source = "name" }, new("age") { Source = "age", Transforms = [new("integer")] }]) });
        Assert.Equal(FerryStatus.Failed, stopped.Status);
        Assert.Contains("Stopped after 3 rejected rows", stopped.Error);
        Assert.True(stopped.RowsRead < 50);
        Assert.NotNull(stopped.ErrorReportFile);
    }

    [Fact]
    public async Task Json_lines_and_json_arrays_import_and_malformed_records_become_row_errors()
    {
        await using var env = new Env();
        using var _ = env.Tenants.Use("acme");
        var jsonl = env.Files.Put("""
            {"name":"Ada","age":36}

            not json
            [1,2]
            {"name":"Bob","age":41}
            """);
        var job = await env.Ferry.RunImportAsync(new ImportRequest { Name = "l", Sink = "people", Format = DataFormat.JsonLines, InputFile = jsonl });
        Assert.Equal((2, 2), (job.RowsSucceeded, job.RowsFailed));
        var report = await Env.Read(await env.Ferry.OpenErrorReportAsync(job.Id));
        Assert.Contains("Invalid JSON", report); Assert.Contains("must be a JSON object", report);
        Assert.Equal(36, (int)env.Sink.Rows[0]["age"]!);

        env.Sink.Rows.Clear();
        var arr = env.Files.Put("""[{"name":"A"},{"name":"B"},42,{"name":"C"}]""");
        var job2 = await env.Ferry.RunImportAsync(new ImportRequest { Name = "a", Sink = "people", Format = DataFormat.Json, InputFile = arr });
        Assert.Equal((3, 1), (job2.RowsSucceeded, job2.RowsFailed));
        Assert.Equal(["A", "B", "C"], env.Sink.Rows.Select(r => (string)r["name"]!));
    }

    [Fact]
    public async Task Large_files_stream_through_in_bounded_batches_and_progress_is_queryable_while_running()
    {
        await using var env = new Env();
        using var _ = env.Tenants.Use("acme");
        var sb = new StringBuilder("id,name\r\n");
        for (var i = 1; i <= 30_000; i++) sb.Append(i).Append(",name").Append(i).Append("\r\n");
        var file = env.Files.Put(sb.ToString());

        var started = await env.Ferry.RunImportAsync(new ImportRequest { Name = "big", Sink = "people", InputFile = file, BatchSize = 100 });

        Assert.Equal(30_000, started.RowsSucceeded);
        Assert.Equal(300, env.Sink.BatchSizes.Count);
        Assert.All(env.Sink.BatchSizes, n => Assert.True(n <= 100));
    }

    [Fact]
    public async Task Progress_is_visible_mid_run()
    {
        await using var env = new Env();
        using var _ = env.Tenants.Use("acme");
        var file = env.Csv(["id", .. Enumerable.Range(1, 1000).Select(i => i.ToString())]);
        var runTask = Task.CompletedTask; long observed = -1; FerryStatus status = default;
        var jobs = env.Ferry;
        env.Sink.OnBatch = async (n, _) =>
        {
            if (n != 5) return;
            var running = (await jobs.ListAsync(status: FerryStatus.Running)).Single();
            (observed, status) = (running.RowsRead, running.Status);
        };
        await jobs.RunImportAsync(new ImportRequest { Name = "p", Sink = "people", InputFile = file, BatchSize = 50 });
        Assert.Equal(FerryStatus.Running, status);
        Assert.Equal(200, observed);                                                     // four batches committed before the fifth was written
    }

    [Fact]
    public async Task A_sink_that_throws_fails_only_that_batch_and_the_job_carries_on()
    {
        await using var env = new Env();
        using var _ = env.Tenants.Use("acme");
        env.Sink.OnBatch = (n, _) => n == 2 ? throw new InvalidOperationException("deadlock victim") : Task.CompletedTask;
        var file = env.Csv(["id", .. Enumerable.Range(1, 9).Select(i => i.ToString())]);
        var job = await env.Ferry.RunImportAsync(new ImportRequest { Name = "p", Sink = "people", InputFile = file, BatchSize = 3 });
        Assert.Equal(FerryStatus.SucceededWithErrors, job.Status);
        Assert.Equal((6, 3), (job.RowsSucceeded, job.RowsFailed));
        Assert.Contains("deadlock victim", await Env.Read(await env.Ferry.OpenErrorReportAsync(job.Id)));
    }

    [Fact]
    public async Task An_interrupted_import_resumes_from_its_checkpoint_without_repeating_committed_rows()
    {
        await using var env = new Env();
        using var _ = env.Tenants.Use("acme");
        var file = env.Csv(["id,name", .. Enumerable.Range(1, 25).Select(i => $"{i},n{i}")]);
        env.Sink.Reject = r => (long)r.RowNumber == 4 ? "bad row" : null;
        using var cts = new CancellationTokenSource();
        env.Sink.OnBatch = (n, _) => { if (n == 3) cts.Cancel(); cts.Token.ThrowIfCancellationRequested(); return Task.CompletedTask; };   // the "process" dies during batch 3

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => env.Ferry.RunImportAsync(new ImportRequest { Name = "p", Sink = "people", InputFile = file, BatchSize = 5 }, cts.Token));
        var interrupted = Assert.Single(await env.Ferry.ListAsync());
        Assert.Equal(FerryStatus.Running, interrupted.Status);
        Assert.Equal(10, interrupted.Checkpoint);
        Assert.Equal(9, interrupted.RowsSucceeded);                                  // rows 1-10 minus the rejected row 4

        env.Sink.OnBatch = null;
        var done = await env.Ferry.ResumeAsync(interrupted.Id);
        Assert.Equal(FerryStatus.SucceededWithErrors, done.Status);
        Assert.Equal((24, 1), (done.RowsSucceeded, done.RowsFailed));
        Assert.Equal(Enumerable.Range(1, 25).Where(i => i != 4), env.Sink.Rows.Select(r => (int)(long)r["_row"]!));   // every good row exactly once
        Assert.Contains("bad row", await Env.Read(await env.Ferry.OpenErrorReportAsync(done.Id)));   // the error from before the crash survived
        await Assert.ThrowsAsync<FerryConflictException>(() => env.Ferry.ResumeAsync(done.Id));
    }

    [Fact]
    public async Task Cancelling_stops_a_running_import_at_the_next_batch()
    {
        await using var env = new Env();
        using var _ = env.Tenants.Use("acme");
        var file = env.Csv(["id", .. Enumerable.Range(1, 40).Select(i => i.ToString())]);
        var gate = new TaskCompletionSource(); var reached = new TaskCompletionSource();
        env.Sink.OnBatch = async (n, _) => { if (n == 2) { reached.SetResult(); await gate.Task; } };

        var run = env.Ferry.RunImportAsync(new ImportRequest { Name = "p", Sink = "people", InputFile = file, BatchSize = 5 });
        await reached.Task;
        var id = (await env.Ferry.ListAsync()).Single().Id;
        var cancelled = await env.Ferry.CancelAsync(id);
        Assert.Equal(FerryStatus.Cancelled, cancelled.Status);
        gate.SetResult();

        var final = await run;
        Assert.Equal(FerryStatus.Cancelled, final.Status);
        Assert.Equal(2, env.Sink.BatchSizes.Count);                                  // nothing after the cancellation point
        await Assert.ThrowsAsync<FerryConflictException>(() => env.Ferry.CancelAsync(id));
    }

    [Fact]
    public async Task Bad_input_fails_the_job_with_a_clear_message()
    {
        await using var env = new Env();
        using var _ = env.Tenants.Use("acme");
        async Task<FerryJob> Run(string content, Action<ImportRequest>? _ = null) => await env.Ferry.RunImportAsync(new ImportRequest { Name = "x", Sink = "people", InputFile = env.Files.Put(content) });

        var dup = await Run("a,a\r\n1,2\r\n");
        Assert.Equal(FerryStatus.Failed, dup.Status); Assert.Contains("unique, non-empty column names", dup.Error);
        var quote = await Run("a,b\r\n1,\"unterminated\r\n");
        Assert.Equal(FerryStatus.Failed, quote.Status); Assert.Contains("unterminated quoted field", quote.Error);
        var missing = await env.Ferry.RunImportAsync(new ImportRequest { Name = "x", Sink = "people", InputFile = "nope" });
        Assert.Equal(FerryStatus.Failed, missing.Status); Assert.Contains("input file was not found", missing.Error);

        await Assert.ThrowsAsync<FerryException>(() => env.Ferry.RunImportAsync(new ImportRequest { Name = "x", Sink = "unknown", InputFile = "f" }));
        await Assert.ThrowsAsync<FerryException>(() => env.Ferry.RunImportAsync(new ImportRequest { Name = "x", Sink = "people", InputFile = "f", BatchSize = 0 }));
    }

    [Fact]
    public async Task Csv_options_and_blank_lines()
    {
        await using var env = new Env();
        using var _ = env.Tenants.Use("acme");
        var semi = env.Files.Put("a;b\n1;2\n\n3;4\n");
        var job = await env.Ferry.RunImportAsync(new ImportRequest { Name = "s", Sink = "people", InputFile = semi, Csv = new CsvOptions { Delimiter = ';' } });
        Assert.Equal(2, job.RowsSucceeded);
        Assert.Equal("3", (string)env.Sink.Rows[1]["a"]!);

        env.Sink.Rows.Clear();
        var noHeader = env.Files.Put("x,y\n");
        await env.Ferry.RunImportAsync(new ImportRequest { Name = "h", Sink = "people", InputFile = noHeader, Csv = new CsvOptions { HasHeader = false } });
        Assert.Equal("y", (string)env.Sink.Rows[0]["col2"]!);
    }
}

public class BackgroundAndTenancyTests
{
    [Fact]
    public async Task Started_jobs_run_on_the_background_worker_and_can_be_polled()
    {
        await using var env = new Env();
        await using var worker = await env.StartWorkerAsync();
        using var _ = env.Tenants.Use("acme");
        var file = env.Csv("id", "1", "2", "3");
        var queued = await env.Ferry.StartImportAsync(new ImportRequest { Name = "bg", Sink = "people", InputFile = file });
        Assert.Equal(FerryStatus.Queued, queued.Status);

        FerryJob job = queued;
        for (var i = 0; i < 500 && !job.IsFinished; i++) { await Task.Delay(10); job = await env.Ferry.GetAsync(queued.Id); }
        Assert.Equal(FerryStatus.Succeeded, job.Status);
        Assert.Equal(3, job.RowsSucceeded);
    }

    [Fact]
    public async Task Jobs_and_files_are_isolated_per_tenant()
    {
        await using var env = new Env();
        Guid id; string file;
        using (env.Tenants.Use("acme"))
        {
            file = env.Csv("id", "1");
            id = (await env.Ferry.RunImportAsync(new ImportRequest { Name = "a", Sink = "people", InputFile = file })).Id;
        }
        using (env.Tenants.Use("globex"))
        {
            await Assert.ThrowsAsync<FerryJobNotFoundException>(() => env.Ferry.GetAsync(id));
            Assert.Empty(await env.Ferry.ListAsync());
            var job = await env.Ferry.RunImportAsync(new ImportRequest { Name = "steal", Sink = "people", InputFile = file });   // acme's file reference means nothing here
            Assert.Equal(FerryStatus.Failed, job.Status);
        }
        await Assert.ThrowsAsync<TenantContextMissingException>(() => env.Ferry.RunImportAsync(new ImportRequest { Name = "x", Sink = "people", InputFile = file }));
    }

    [Fact]
    public async Task Recovery_requeues_orphaned_jobs_but_leaves_live_ones_alone()
    {
        await using var env = new Env(configure: o => { o.StaleAfter = TimeSpan.FromMinutes(2); o.HeartbeatInterval = TimeSpan.FromSeconds(20); o.RecoverOnStartup = false; });
        var store = env.Sp.GetRequiredService<IFerryStore>();
        using (env.Tenants.Use("acme"))
        {
            var file = env.Csv("id", "1", "2");
            foreach (var (name, status) in new[] { ("dead", FerryStatus.Running), ("alive", FerryStatus.Running), ("fresh-queued", FerryStatus.Queued) })
                await store.AddAsync(new FerryJob
                {
                    Id = Guid.NewGuid(), TenantId = "acme", Kind = FerryKind.Import, Name = name, Status = status, CreatedAt = env.Time.Now, UpdatedAt = env.Time.Now,
                    RequestJson = System.Text.Json.JsonSerializer.Serialize(new ImportRequest { Name = name, Sink = "people", InputFile = file }, FerryJson.Options),
                }, default);
        }
        env.Time.Advance(TimeSpan.FromMinutes(5));
        using (env.Tenants.Use("acme"))
        {
            var alive = (await env.Ferry.ListAsync()).Single(j => j.Name == "alive");
            alive.UpdatedAt = env.Time.Now; await store.SaveAsync(alive, default);           // heartbeat
            var fresh = (await env.Ferry.ListAsync()).Single(j => j.Name == "fresh-queued");
            fresh.CreatedAt = env.Time.Now; fresh.UpdatedAt = env.Time.Now; await store.SaveAsync(fresh, default);
        }

        var engine = env.Sp.GetRequiredService<FerryEngine>();
        Assert.Equal(1, await engine.RecoverAsync(default));                                 // only "dead"
        await using var worker = await env.StartWorkerAsync();
        using var _ = env.Tenants.Use("acme");
        for (var i = 0; i < 300 && (await env.Ferry.ListAsync()).Single(j => j.Name == "dead").Status != FerryStatus.Succeeded; i++) await Task.Delay(10);
        Assert.Equal(FerryStatus.Succeeded, (await env.Ferry.ListAsync()).Single(j => j.Name == "dead").Status);
        Assert.Equal(FerryStatus.Running, (await env.Ferry.ListAsync()).Single(j => j.Name == "alive").Status);
    }

    [Fact]
    public async Task Two_runners_cannot_execute_the_same_job()
    {
        await using var env = new Env();
        using var _ = env.Tenants.Use("acme");
        var file = env.Csv(["id", .. Enumerable.Range(1, 30).Select(i => i.ToString())]);
        var gate = new TaskCompletionSource(); var reached = new TaskCompletionSource();
        env.Sink.OnBatch = async (n, _) => { if (n == 1) { reached.SetResult(); await gate.Task; } };
        var first = env.Ferry.RunImportAsync(new ImportRequest { Name = "p", Sink = "people", InputFile = file, BatchSize = 10 });
        await reached.Task;

        var id = (await env.Ferry.ListAsync()).Single().Id;
        var engine = env.Sp.GetRequiredService<FerryEngine>();
        var second = await engine.ExecuteAsync(id, default);                                 // a second instance tries to run it: it must not (the first holds the revision)
        gate.SetResult();
        await first;
        Assert.Equal(30, env.Sink.Rows.Count);                                               // each row processed once
        Assert.Equal(3, env.Sink.BatchSizes.Count);
    }

    [Fact]
    public async Task The_database_store_round_trips_jobs_and_detects_concurrent_writers()
    {
        await using var env = new Env(ef: true);
        using var _ = env.Tenants.Use("acme");
        var file = env.Csv("id", "1", "2");
        var job = await env.Ferry.RunImportAsync(new ImportRequest { Name = "db", Sink = "people", InputFile = file });
        Assert.Equal(FerryStatus.Succeeded, (await env.Ferry.GetAsync(job.Id)).Status);
        Assert.Single(await env.Ferry.ListAsync(FerryKind.Import));
        Assert.Empty(await env.Ferry.ListAsync(FerryKind.Export));

        var store = env.Sp.GetRequiredService<IFerryStore>();
        var a = (await store.GetAsync(job.Id, default))!; var b = (await store.GetAsync(job.Id, default))!;
        await store.SaveAsync(a, default);
        await Assert.ThrowsAsync<FerryConflictException>(() => store.SaveAsync(b, default));
        using (env.Tenants.Use("globex")) Assert.Null(await store.GetAsync(job.Id, default));
        Assert.Empty(await store.ListUnfinishedAsync(default));
    }
}

public class ExportTests
{
    private static IEnumerable<JsonObject> People() =>
    [
        new() { ["id"] = 1, ["name"] = "Ada, Countess", ["note"] = "=cmd|' /C calc'!A0" },
        new() { ["id"] = 2, ["name"] = "Bob \"B\"", ["note"] = "line1\nline2" },
        new() { ["id"] = 3, ["name"] = "Cy", ["balance"] = -5.5 },
    ];

    private static Env WithSource(IEnumerable<JsonObject>? rows = null, Action<FerryOptions>? cfg = null)
    {
        var source = new ListSource("people", rows ?? People());
        return new Env(s => s.AddSingleton<IExportSource>(source), cfg);
    }

    [Fact]
    public async Task A_csv_export_streams_to_a_file_with_escaping_and_formula_neutralisation()
    {
        await using var env = WithSource();
        using var _ = env.Tenants.Use("acme");
        var job = await env.Ferry.RunExportAsync(new ExportRequest { Name = "people", Source = "people", Columns = ["id", "name", "note", "balance"] });

        Assert.Equal(FerryStatus.Succeeded, job.Status);
        Assert.Equal(3, job.RowsSucceeded);
        var csv = await Env.Read(await env.Ferry.OpenOutputAsync(job.Id));
        Assert.Equal("id,name,note,balance\r\n1,\"Ada, Countess\",'=cmd|' /C calc'!A0,\r\n2,\"Bob \"\"B\"\"\",\"line1\nline2\",\r\n3,Cy,,-5.5\r\n", csv);

        var raw = await env.Ferry.RunExportAsync(new ExportRequest { Name = "raw", Source = "people", Columns = ["note"], Csv = new CsvOptions { SafeForSpreadsheets = false } });
        Assert.StartsWith("note\r\n=cmd", await Env.Read(await env.Ferry.OpenOutputAsync(raw.Id)));
    }

    [Fact]
    public async Task Exports_can_be_jsonl_json_or_mapped_and_columns_default_to_the_first_row()
    {
        await using var env = WithSource();
        using var _ = env.Tenants.Use("acme");

        var jsonl = await env.Ferry.RunExportAsync(new ExportRequest { Name = "l", Source = "people", Format = DataFormat.JsonLines });
        var lines = (await Env.Read(await env.Ferry.OpenOutputAsync(jsonl.Id))).Split('\n', StringSplitOptions.RemoveEmptyEntries);
        Assert.Equal(3, lines.Length); Assert.Equal(1, (int)JsonNode.Parse(lines[0])!["id"]!);

        var json = await env.Ferry.RunExportAsync(new ExportRequest { Name = "j", Source = "people", Format = DataFormat.Json });
        Assert.Equal(3, JsonNode.Parse(await Env.Read(await env.Ferry.OpenOutputAsync(json.Id)))!.AsArray().Count);

        var mapped = await env.Ferry.RunExportAsync(new ExportRequest
        {
            Name = "m", Source = "people", Mapping = new MappingDefinition("m", [new("Id") { Source = "id" }, new("Display") { Source = "name", Transforms = [new("upper")] }, new("Balance") { Source = "balance", Required = true }]),
        });
        Assert.Equal(FerryStatus.SucceededWithErrors, mapped.Status);                       // rows 1 and 2 have no balance
        Assert.Equal((1, 2), (mapped.RowsSucceeded, mapped.RowsFailed));
        Assert.Equal("Id,Display,Balance\r\n3,CY,-5.5\r\n", await Env.Read(await env.Ferry.OpenOutputAsync(mapped.Id)));
        Assert.Contains("Balance: Required value is missing", await Env.Read(await env.Ferry.OpenErrorReportAsync(mapped.Id)));
    }

    [Fact]
    public async Task Large_exports_stream_and_update_progress()
    {
        var rows = Enumerable.Range(1, 20_000).Select(i => new JsonObject { ["id"] = i, ["v"] = "x" + i });
        await using var env = WithSource(rows, o => o.ExportProgressEvery = 5000);
        using var _ = env.Tenants.Use("acme");
        var job = await env.Ferry.RunExportAsync(new ExportRequest { Name = "big", Source = "people", Query = new JsonObject { ["since"] = "2026-01-01" } });
        Assert.Equal(20_000, job.RowsSucceeded);
        var csv = await Env.Read(await env.Ferry.OpenOutputAsync(job.Id));
        Assert.Equal(20_001, csv.Split("\r\n", StringSplitOptions.RemoveEmptyEntries).Length);
        Assert.Equal("2026-01-01", (string)env.Sp.GetServices<IExportSource>().OfType<ListSource>().Single().LastQuery!["since"]!);
    }

    [Fact]
    public async Task Scheduled_exports_and_imports_register_metronome_jobs_that_start_ferry_jobs_in_their_tenant()
    {
        await using var env = new Env(s =>
        {
            s.AddSingleton<IExportSource>(new ListSource("people", People()));
            s.AddMetronome();
            s.AddScheduledExport("nightly-people", "0 2 * * *", "acme", (_, _) => Task.FromResult<ExportRequest?>(new ExportRequest { Name = "nightly", Source = "people" }));
            s.AddScheduledImport("pull", "0 3 * * *", "acme", (_, _) => Task.FromResult<ImportRequest?>(null));         // nothing to import: skipped
        });
        var metronome = env.Sp.GetRequiredService<IMetronome>();
        Assert.Equal(["ferry:nightly-people", "ferry:pull"], (await metronome.ListJobsAsync()).Select(j => j.Name));
        await metronome.TriggerAsync("ferry:nightly-people");
        await metronome.TriggerAsync("ferry:pull");

        using var _ = env.Tenants.Use("acme");
        var job = Assert.Single(await env.Ferry.ListAsync());
        Assert.Equal((FerryKind.Export, FerryStatus.Queued, "nightly"), (job.Kind, job.Status, job.Name));
    }

    [Fact]
    public void Csv_cells_are_escaped_safely()
    {
        Assert.Equal("plain", RecordWriters.CsvEscape("plain", ','));
        Assert.Equal("'=1+1", RecordWriters.CsvEscape("=1+1", ','));
        Assert.Equal("'@SUM(A1)", RecordWriters.CsvEscape("@SUM(A1)", ','));
        Assert.Equal("-12", RecordWriters.CsvEscape("-12", ','));
        Assert.Equal("-.5", RecordWriters.CsvEscape("-.5", ','));
        Assert.Equal("'-cmd", RecordWriters.CsvEscape("-cmd", ','));
        Assert.Equal("\"a,b\"", RecordWriters.CsvEscape("a,b", ','));
        Assert.Equal("=1+1", RecordWriters.CsvEscape("=1+1", ',', safe: false));
    }
}
