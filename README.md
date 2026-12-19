# Ferry

Bulk import and export for onboarding and migration. Files are streamed record by record, mapped with Weave, written in batches, and jobs are resumable, with progress you can query and a downloadable error report.

Use it when a customer needs to upload ten thousand rows of customers, or export everything to CSV, without loading it all into memory or losing progress on a crash.

## Install

```bash
dotnet add package Abderrelmsd.Ferry
```

## Quick start

```csharp
services.AddWeave(); services.AddFerry();            // plus AddFerryBedrockData() and AddFerrySiloFiles()
services.AddImportSink<CustomerSink>();                           // IImportSink { Name = "customers" }
services.AddExportSource<CustomerSource>();                       // IExportSource { Name = "customers" }

var mapping = new MappingDefinition("customers", [
    new("fullName") { Source = "name", Transforms = [new("trim")], Required = true },
    new("age") { Source = "age", Transforms = [new("integer")] }]);

var job = await ferry.StartImportAsync(new ImportRequest { Name = "Q1 customers", Sink = "customers", InputFile = siloObjectId, Mapping = mapping });
job = await ferry.GetAsync(job.Id);            // Queued -> Running (RowsRead / Succeeded / Failed, Checkpoint) -> Succeeded | SucceededWithErrors | Failed
using var errors = await ferry.OpenErrorReportAsync(job.Id);       // CSV: row,error,data
await ferry.ResumeAsync(job.Id);               // continue an interrupted import from its checkpoint
await ferry.CancelAsync(job.Id);

await ferry.StartExportAsync(new ExportRequest { Name = "all", Source = "customers", Format = DataFormat.Csv, Columns = ["id", "name"] });

services.AddScheduledExport("nightly", "0 2 * * *", "acme", (sp, ct) => Task.FromResult<ExportRequest?>(new() { Name = "nightly", Source = "customers" }));   // Metronome
```

Event: `ferry.job-finished`.

## Your seam: sinks and sources

- `IImportSink.WriteAsync(batch)` writes rows and returns the ones it rejected; the rest succeed. An exception fails only that batch's rows. **Sinks must be idempotent per row**, because a resumed job may replay the batch that was in flight.
- `IExportSource.ReadAsync` streams the rows to export.

## Streaming, never loading

Inputs are read record by record: XLSX aside, CSV (an RFC 4180 reader that handles quotes, escaped quotes, embedded newlines, BOM and CRLF), JSON Lines, and a top-level JSON array. Rows go to the sink in batches (`BatchSize`, default 500). Exports pull from an `IAsyncEnumerable` and write straight to a temporary file. Only one batch is in memory, and the error report and export are spooled to temporary files.

## Reading without a job

`IFerryReader.PreviewAsync(stream, format)` returns the columns, the first rows and the malformed ones, for an import screen to show
before the user maps the columns; `ReadAsync` streams every record. Neither needs a job or a file store.

XLSX is read from the first worksheet (the first row names the columns, blank rows are skipped, dates come out as ISO 8601 and numbers
in invariant form). A workbook is loaded whole, so keep XLSX to the sizes people upload; export is CSV or JSON (Kiln renders workbooks).

## Mapping

An optional Weave `MappingDefinition` is applied to each record. A failed mapping rejects that row, not the job. Blank CSV cells count as missing, so `Required` and `Default` behave as people expect.

## Jobs

A job is durable and queryable. It stores status, counts, a checkpoint, file references and the serialized request, so any instance can run or resume it.

- **Progress** is saved after every batch and at a heartbeat interval.
- **Checkpoint** is the last source row whose outcome is final (written, or recorded as rejected). `ResumeAsync` skips up to it. Rejected rows are saved to the error report *before* the checkpoint moves past them, so an interruption never loses errors.
- **One runner per job.** Claiming a job is a revision-checked save. A `Running` job with a fresh heartbeat is left alone by workers and recovery; only an explicit `ResumeAsync` takes over. A runner that finds its revision changed (cancelled or taken over) stops silently. `Cancel` takes effect at the next batch boundary, and committed rows stay committed.
- **On demand or in the background.** `Run*` executes in the caller; `Start*` queues for an in-process worker (`MaxConcurrentJobs`). The job store, not the queue, is the source of truth: startup recovery (and the optional Metronome `ferry:recover` job) re-enqueues orphaned jobs. Scheduled imports and exports are Metronome jobs (`AddScheduledImport` and `AddScheduledExport`).

## Errors

`MaxErrors` (default 10,000; 0 means unlimited) fails a job that is mostly garbage and bounds the report. Malformed CSV structure (duplicate headers, an unterminated quote) fails the job with a precise message. Malformed *records* (wrong column count, a bad JSON line) are row errors.

The **error report** is a plain CSV (`row,error,data`) served by `OpenErrorReportAsync`. It sits behind `IFerryFileStore`, so a richer report (for example one rendered by Kiln) can replace it later without changing callers. Report and export cells are neutralized against spreadsheet formula injection (`= + - @` get a leading `'`; plain negative numbers are left alone). Set `CsvOptions.SafeForSpreadsheets = false` for exact round-trip files.

## Files

Files live behind `IFerryFileStore`: in-memory for tests, or `SiloFerryFileStore`, where objects go through Silo's malware scan and encryption and the file reference is the Silo object id. Superseded error-report versions are purged. The Silo adapter is thin and has not been exercised against a live Silo.

## Tenancy

Jobs are tenant-scoped with RLS. All API calls act on the ambient tenant, background execution re-enters the job's tenant, and a file reference from another tenant simply fails to open. Only recovery reads across tenants, using the system context.

## Configuration

Section `Ferry`.

| Option | Default | Meaning |
|---|---|---|
| `MaxConcurrentJobs` | `2` | Jobs the in-process worker runs at once |
| `StaleAfter` | `2 min` | Heartbeat age after which a `Running` job counts as orphaned |
| `HeartbeatInterval` | `20 s` | How often a running job saves progress |
| `ExportProgressEvery` | `1000` | Rows between progress saves during exports |
| `RecoverOnStartup` | `true` | Re-enqueue orphaned jobs at startup |

Per request: `BatchSize`, `MaxErrors`, `Format` (CSV, JSON Lines, JSON), and `Csv` options (`Delimiter`, `HasHeader`, `SafeForSpreadsheets`).

## Depends on

Weave (and, through it, Bridge), Bedrock, Metronome, Silo and Mesh.
