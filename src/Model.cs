using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using Mesh;
using Weave;

namespace Ferry;

public enum FerryKind { Import, Export }

public enum FerryStatus { Queued = 0, Running = 1, Succeeded = 2, SucceededWithErrors = 3, Failed = 4, Cancelled = 5 }

/// <summary>File formats. <see cref="Xlsx"/> is read (its first worksheet), not written.</summary>
public enum DataFormat { Csv, JsonLines, Json, Xlsx }

public sealed class CsvOptions
{
    public char Delimiter { get; init; } = ',';
    /// <summary>First row holds column names (import: required to name fields when true; when false, columns are <c>col1, col2…</c>).</summary>
    public bool HasHeader { get; init; } = true;
    /// <summary>Exports: prefix cells that start with <c>= + - @</c> with an apostrophe so spreadsheets don't execute them as formulas (numbers like <c>-5</c> are left alone). Turn off for machine-to-machine files that must round-trip exactly.</summary>
    public bool SafeForSpreadsheets { get; init; } = true;
}

/// <summary>Describes one import. Serialised into the job so a queued or interrupted job can be picked up by any instance.</summary>
public sealed class ImportRequest
{
    public required string Name { get; init; }
    /// <summary>The registered <see cref="IImportSink"/> that receives mapped rows.</summary>
    public required string Sink { get; init; }
    public DataFormat Format { get; init; } = DataFormat.Csv;
    public CsvOptions Csv { get; init; } = new();
    /// <summary>File reference in the <see cref="IFerryFileStore"/> (a Silo object id with the Silo store).</summary>
    public required string InputFile { get; init; }
    /// <summary>Weave mapping applied to each source record; without it the record goes to the sink as read.</summary>
    public MappingDefinition? Mapping { get; init; }
    public int BatchSize { get; init; } = 500;
    /// <summary>The job fails once this many rows have failed (bounds the error report). 0 = never stop for errors.</summary>
    public int MaxErrors { get; init; } = 10_000;
    public string? RequestedBy { get; init; }
}

public sealed class ExportRequest
{
    public required string Name { get; init; }
    public required string Source { get; init; }
    public DataFormat Format { get; init; } = DataFormat.Csv;
    public CsvOptions Csv { get; init; } = new();
    /// <summary>Passed to the source (filters, date range…).</summary>
    public JsonObject? Query { get; init; }
    public MappingDefinition? Mapping { get; init; }
    /// <summary>CSV column order. Default: the mapping's targets, else the first row's fields.</summary>
    public List<string>? Columns { get; init; }
    public string? FileName { get; init; }
    public string? RequestedBy { get; init; }
}

public sealed class FerryJob
{
    public Guid Id { get; set; }
    public string TenantId { get; set; } = "";
    public FerryKind Kind { get; set; }
    public string Name { get; set; } = "";
    public FerryStatus Status { get; set; }
    /// <summary>The serialised <see cref="ImportRequest"/> / <see cref="ExportRequest"/>.</summary>
    public string RequestJson { get; set; } = "{}";
    public long RowsRead { get; set; }
    public long RowsSucceeded { get; set; }
    public long RowsFailed { get; set; }
    /// <summary>Import: the highest source row already committed to the sink. A resumed job skips rows up to it.</summary>
    public long Checkpoint { get; set; }
    public string? OutputFile { get; set; }
    public string? ErrorReportFile { get; set; }
    public string? Error { get; set; }
    public string? RequestedBy { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset? StartedAt { get; set; }
    public DateTimeOffset? UpdatedAt { get; set; }
    public DateTimeOffset? FinishedAt { get; set; }
    public long Rev { get; set; }

    public bool IsFinished => Status is FerryStatus.Succeeded or FerryStatus.SucceededWithErrors or FerryStatus.Failed or FerryStatus.Cancelled;
    public FerryJob Clone() => (FerryJob)MemberwiseClone();
}

// ---- integration points ---------------------------------------------------------------------------------

/// <param name="RowNumber">1-based data row (the header is not counted).</param>
public sealed record ImportRow(long RowNumber, JsonObject Data);

/// <param name="Error">Why this row was rejected.</param>
public sealed record RowError(long RowNumber, string Error);

/// <summary>The first rows of a file, read without a job: what an import screen shows before the user maps the columns.</summary>
public sealed record FilePreview(IReadOnlyList<string> Columns, IReadOnlyList<JsonObject> Rows, IReadOnlyList<RowError> Errors, bool HasMore);

/// <summary>Reads files without a job or file store: a preview of the first rows, or every record of a stream.</summary>
public interface IFerryReader
{
    /// <summary>The columns and first <paramref name="rows"/> rows (malformed ones as errors). Throws <see cref="FerryException"/> for an unreadable file.</summary>
    Task<FilePreview> PreviewAsync(Stream input, DataFormat format, CsvOptions? csv = null, int rows = 20, CancellationToken cancellationToken = default);

    /// <summary>Every record in order: its row number and fields, or its parse error.</summary>
    IAsyncEnumerable<(long RowNumber, JsonObject? Data, string? Error)> ReadAsync(Stream input, DataFormat format, CsvOptions? csv = null, CancellationToken cancellationToken = default);
}

public sealed record ImportContext(Guid JobId, string TenantId, string JobName);

/// <summary>Receives mapped rows in batches. Implement per product/entity. Must be idempotent per row (a resumed job may replay the last batch).</summary>
public interface IImportSink
{
    string Name { get; }
    /// <summary>Writes the batch and returns the rows that were rejected (all others succeeded). Throwing fails the whole batch's rows without stopping the job.</summary>
    Task<IReadOnlyList<RowError>> WriteAsync(IReadOnlyList<ImportRow> rows, ImportContext context, CancellationToken cancellationToken);
}

public sealed record ExportContext(Guid JobId, string TenantId, JsonObject? Query);

/// <summary>Streams the rows to export. Enumerate lazily — never materialise the whole set.</summary>
public interface IExportSource
{
    string Name { get; }
    IAsyncEnumerable<JsonObject> ReadAsync(ExportContext context, CancellationToken cancellationToken);
}

/// <summary>Where import inputs, exports and error reports live. Tenant-scoped by construction (references are opaque to callers).</summary>
public interface IFerryFileStore
{
    Task<string> SaveAsync(string fileName, string contentType, Stream content, CancellationToken cancellationToken);
    Task<Stream?> OpenReadAsync(string fileRef, CancellationToken cancellationToken);
    /// <summary>Removes a file this store created (superseded error reports). Missing files are ignored.</summary>
    Task DeleteAsync(string fileRef, CancellationToken cancellationToken);
}

public interface IFerryStore
{
    Task AddAsync(FerryJob job, CancellationToken ct);
    /// <summary>Saves iff the stored <see cref="FerryJob.Rev"/> matches; increments it.</summary>
    Task SaveAsync(FerryJob job, CancellationToken ct);
    Task<FerryJob?> GetAsync(Guid id, CancellationToken ct);
    Task<IReadOnlyList<FerryJob>> ListAsync(FerryKind? kind, FerryStatus? status, int take, CancellationToken ct);
    /// <summary>Cross-tenant: jobs still Queued or Running (for start-up recovery).</summary>
    Task<IReadOnlyList<FerryJob>> ListUnfinishedAsync(CancellationToken ct);
}

public interface IFerry
{
    /// <summary>Queues an import for the background worker and returns immediately. Poll <see cref="GetAsync"/> for progress.</summary>
    Task<FerryJob> StartImportAsync(ImportRequest request, CancellationToken cancellationToken = default);
    Task<FerryJob> StartExportAsync(ExportRequest request, CancellationToken cancellationToken = default);
    /// <summary>Runs an import in the calling task and returns when it finishes.</summary>
    Task<FerryJob> RunImportAsync(ImportRequest request, CancellationToken cancellationToken = default);
    Task<FerryJob> RunExportAsync(ExportRequest request, CancellationToken cancellationToken = default);

    Task<FerryJob> GetAsync(Guid jobId, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<FerryJob>> ListAsync(FerryKind? kind = null, FerryStatus? status = null, int take = 50, CancellationToken cancellationToken = default);
    /// <summary>Stops a queued or running job at the next batch boundary. Rows already committed stay committed.</summary>
    Task<FerryJob> CancelAsync(Guid jobId, CancellationToken cancellationToken = default);
    /// <summary>Continues an interrupted or failed import from its checkpoint (inline).</summary>
    Task<FerryJob> ResumeAsync(Guid jobId, CancellationToken cancellationToken = default);

    /// <summary>The CSV of rejected rows (<c>row,error,…original fields</c>), or null when the job has none.</summary>
    Task<Stream?> OpenErrorReportAsync(Guid jobId, CancellationToken cancellationToken = default);
    /// <summary>The exported file, or null (imports, or not finished).</summary>
    Task<Stream?> OpenOutputAsync(Guid jobId, CancellationToken cancellationToken = default);
}

[EventName("ferry.job-finished")]
public sealed record FerryJobFinished(Guid JobId, FerryKind Kind, string Name, FerryStatus Status, long RowsSucceeded, long RowsFailed);

public class FerryException(string message) : Exception(message);
public sealed class FerryJobNotFoundException(Guid id) : FerryException($"No ferry job {id} in this tenant.");
public sealed class FerryConflictException(string message) : FerryException(message);

internal static class FerryJson
{
    public static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web)
    {
        Converters = { new JsonStringEnumConverter() },
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };
}
