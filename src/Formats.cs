using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace Ferry;

/// <summary>One record read from an input file. <see cref="ParseError"/> is set for a malformed record (the job records it as a failed row and carries on).</summary>
internal sealed record SourceRecord(long RowNumber, JsonObject? Data, string? Raw, string? ParseError = null);

internal static class RecordReaders
{
    public static IAsyncEnumerable<SourceRecord> Read(DataFormat format, Stream input, CsvOptions csv, CancellationToken ct) => format switch
    {
        DataFormat.Csv => ReadCsv(input, csv, ct),
        DataFormat.JsonLines => ReadJsonLines(input, ct),
        DataFormat.Json => ReadJsonArray(input, ct),
        DataFormat.Xlsx => ReadXlsx(input, csv, ct),
        _ => throw new FerryException($"Unsupported format {format}."),
    };

    // ---- XLSX (the first worksheet; the workbook is loaded whole, so keep imports to sizes people upload) -------------

    public static async IAsyncEnumerable<SourceRecord> ReadXlsx(Stream input, CsvOptions o, [EnumeratorCancellation] CancellationToken ct)
    {
        var buffer = new MemoryStream();
        await input.CopyToAsync(buffer, ct);
        buffer.Position = 0;
        ClosedXML.Excel.XLWorkbook workbook;
        try { workbook = new ClosedXML.Excel.XLWorkbook(buffer); }
        catch (Exception ex) when (ex is not OperationCanceledException) { throw new FerryException("Unreadable XLSX: " + ex.Message); }

        using (workbook)
        {
            var sheet = workbook.Worksheets.FirstOrDefault() ?? throw new FerryException("The workbook has no worksheet.");
            var used = sheet.RangeUsed();
            if (used is null) yield break;
            var width = used.ColumnCount();
            string[]? header = null;
            long row = 0;
            foreach (var line in used.Rows())
            {
                ct.ThrowIfCancellationRequested();
                var cells = Enumerable.Range(1, width).Select(i => CellText(line.Cell(i))).ToArray();
                if (header is null && o.HasHeader)
                {
                    header = cells.Select(h => h.Trim()).ToArray();
                    if (header.Any(string.IsNullOrEmpty) || header.Distinct(StringComparer.OrdinalIgnoreCase).Count() != header.Length)
                        throw new FerryException("The worksheet's first row must have unique, non-empty column names.");
                    continue;
                }

                if (cells.All(string.IsNullOrEmpty)) continue;
                header ??= Enumerable.Range(1, width).Select(i => "col" + i).ToArray();
                row++;
                var obj = new JsonObject();
                for (var i = 0; i < header.Length; i++) obj[header[i]] = cells[i];
                yield return new SourceRecord(row, obj, null);
            }
        }
    }

    // Text as people see it, in a form the mapping transforms parse: dates as ISO 8601, numbers in invariant form.
    private static string CellText(ClosedXML.Excel.IXLCell cell) => cell.Value.Type switch
    {
        ClosedXML.Excel.XLDataType.Blank => "",
        ClosedXML.Excel.XLDataType.Number => cell.Value.GetNumber().ToString(System.Globalization.CultureInfo.InvariantCulture),
        ClosedXML.Excel.XLDataType.DateTime => cell.Value.GetDateTime() is var d && d.TimeOfDay == TimeSpan.Zero
            ? d.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture)
            : d.ToString("yyyy-MM-ddTHH:mm:ss", System.Globalization.CultureInfo.InvariantCulture),
        ClosedXML.Excel.XLDataType.Boolean => cell.Value.GetBoolean() ? "true" : "false",
        _ => cell.GetFormattedString(),
    };

    // ---- CSV (RFC 4180: quotes, doubled quotes, embedded newlines, CRLF or LF, BOM) -----------------------------

    private const int MaxRecordChars = 1_000_000;

    public static async IAsyncEnumerable<SourceRecord> ReadCsv(Stream input, CsvOptions o, [EnumeratorCancellation] CancellationToken ct)
    {
        using var reader = new StreamReader(input, Encoding.UTF8, detectEncodingFromByteOrderMarks: true, bufferSize: 64 * 1024, leaveOpen: true);
        string[]? header = null;
        long row = 0;

        while (true)
        {
            var (fields, raw, ok, error) = await ReadRecordAsync(reader, o.Delimiter, ct);
            if (fields is null && error is null) yield break;
            if (error is not null) throw new FerryException($"Unreadable CSV near row {row + 1}: {error}");   // an unterminated quote can't be recovered from

            if (header is null && o.HasHeader)
            {
                header = fields!.Select(h => h.Trim()).ToArray();
                if (header.Length == 0 || header.Any(string.IsNullOrEmpty) || header.Distinct(StringComparer.OrdinalIgnoreCase).Count() != header.Length)
                    throw new FerryException("The CSV header must have unique, non-empty column names.");
                continue;
            }
            if (fields!.Length == 1 && fields[0].Length == 0 && header is not null && header.Length > 1) continue;   // blank line
            header ??= Enumerable.Range(1, fields.Length).Select(i => "col" + i).ToArray();

            row++;
            if (fields.Length != header.Length)
            {
                yield return new SourceRecord(row, null, raw, $"Expected {header.Length} columns but found {fields.Length}.");
                continue;
            }
            var obj = new JsonObject();
            for (var i = 0; i < header.Length; i++) obj[header[i]] = fields[i];
            yield return new SourceRecord(row, obj, raw);
        }
    }

    private static async Task<(string[]? Fields, string Raw, bool Ok, string? Error)> ReadRecordAsync(StreamReader r, char delimiter, CancellationToken ct)
    {
        var fields = new List<string>();
        var field = new StringBuilder();
        var raw = new StringBuilder();
        var inQuotes = false; var any = false; var quotedField = false;
        var buffer = new char[1];

        while (true)
        {
            ct.ThrowIfCancellationRequested();
            var c = r.Read();
            if (c < 0)
            {
                if (inQuotes) return (null, raw.ToString(), false, "unterminated quoted field");
                if (!any) return (null, "", true, null);
                fields.Add(field.ToString());
                return (fields.ToArray(), raw.ToString(), true, null);
            }
            any = true;
            if (raw.Length < 4096) raw.Append((char)c);
            if (field.Length + raw.Length > MaxRecordChars * 2 || raw.Length > MaxRecordChars) return (null, "", false, "record too large");

            var ch = (char)c;
            if (inQuotes)
            {
                if (ch == '"')
                {
                    if (r.Peek() == '"') { r.Read(); field.Append('"'); if (raw.Length < 4096) raw.Append('"'); }
                    else inQuotes = false;
                }
                else field.Append(ch);
                continue;
            }
            if (ch == '"' && field.Length == 0 && !quotedField) { inQuotes = true; quotedField = true; continue; }
            if (ch == delimiter) { fields.Add(field.ToString()); field.Clear(); quotedField = false; continue; }
            if (ch == '\r') { if (r.Peek() == '\n') r.Read(); fields.Add(field.ToString()); return (fields.ToArray(), raw.ToString().TrimEnd('\r', '\n'), true, null); }
            if (ch == '\n') { fields.Add(field.ToString()); return (fields.ToArray(), raw.ToString().TrimEnd('\r', '\n'), true, null); }
            field.Append(ch);
        }
    }

    // ---- JSON lines ------------------------------------------------------------------------------------------

    public static async IAsyncEnumerable<SourceRecord> ReadJsonLines(Stream input, [EnumeratorCancellation] CancellationToken ct)
    {
        using var reader = new StreamReader(input, Encoding.UTF8, true, 64 * 1024, leaveOpen: true);
        long row = 0;
        while (await reader.ReadLineAsync(ct) is { } line)
        {
            if (string.IsNullOrWhiteSpace(line)) continue;
            row++;
            var raw = line.Length > 4096 ? line[..4096] : line;
            JsonNode? node = null; string? error = null;
            try { node = JsonNode.Parse(line); } catch (JsonException ex) { error = "Invalid JSON: " + ex.Message; }
            if (error is null && node is not JsonObject) error = "Each line must be a JSON object.";
            yield return error is null ? new SourceRecord(row, (JsonObject)node!, raw) : new SourceRecord(row, null, raw, error);
        }
    }

    // ---- a top-level JSON array, streamed element by element -----------------------------------------------

    public static async IAsyncEnumerable<SourceRecord> ReadJsonArray(Stream input, [EnumeratorCancellation] CancellationToken ct)
    {
        long row = 0;
        await foreach (var element in JsonSerializer.DeserializeAsyncEnumerable<JsonElement>(input, new JsonSerializerOptions(JsonSerializerDefaults.Web), ct))
        {
            row++;
            if (element.ValueKind != JsonValueKind.Object) { yield return new SourceRecord(row, null, element.ToString(), "Each array element must be an object."); continue; }
            yield return new SourceRecord(row, JsonNode.Parse(element.GetRawText())!.AsObject(), null);
        }
    }
}

/// <summary>Streaming writers for exports.</summary>
internal interface IRecordWriter : IAsyncDisposable
{
    Task WriteAsync(JsonObject row, CancellationToken ct);
    Task CompleteAsync(CancellationToken ct);
}

internal static class RecordWriters
{
    public static IRecordWriter Create(DataFormat format, Stream output, CsvOptions csv, IReadOnlyList<string>? columns) => format switch
    {
        DataFormat.Xlsx => throw new FerryException("XLSX is read, not written: export CSV, or render a workbook with Kiln."),
        DataFormat.Csv => new CsvWriter(output, csv, columns),
        DataFormat.JsonLines => new JsonLinesWriter(output),
        DataFormat.Json => new JsonArrayWriter(output),
        _ => throw new FerryException($"Unsupported format {format}."),
    };

    internal static string CsvEscape(string? v, char delimiter, bool safe = true)
    {
        v ??= "";
        // neutralise spreadsheet formula injection in cells that start with = + - @ (tab/CR too)
        if (safe && v.Length > 0 && (v[0] is '=' or '+' or '@' or '\t' or '\r' || (v[0] == '-' && v.Length > 1 && !char.IsDigit(v[1]) && v[1] != '.'))) v = "'" + v;
        return v.IndexOfAny([delimiter, '"', '\r', '\n']) >= 0 ? "\"" + v.Replace("\"", "\"\"") + "\"" : v;
    }

    private sealed class CsvWriter(Stream output, CsvOptions o, IReadOnlyList<string>? columns) : IRecordWriter
    {
        private readonly StreamWriter _w = new(output, new UTF8Encoding(false), 64 * 1024, leaveOpen: true) { NewLine = "\r\n" };
        private List<string>? _columns = columns?.ToList();

        public async Task WriteAsync(JsonObject row, CancellationToken ct)
        {
            if (_columns is null)
            {
                _columns = row.Select(k => k.Key).ToList();
                if (o.HasHeader) await _w.WriteLineAsync(string.Join(o.Delimiter, _columns.Select(c => CsvEscape(c, o.Delimiter, o.SafeForSpreadsheets))));
            }
            else if (_headerPending)
            {
                _headerPending = false;
                if (o.HasHeader) await _w.WriteLineAsync(string.Join(o.Delimiter, _columns.Select(c => CsvEscape(c, o.Delimiter, o.SafeForSpreadsheets))));
            }
            await _w.WriteLineAsync(string.Join(o.Delimiter, _columns.Select(c => CsvEscape(Cell(row[c]), o.Delimiter, o.SafeForSpreadsheets))));
        }

        private bool _headerPending = columns is not null;

        private static string? Cell(JsonNode? n) => n switch
        {
            null => "",
            JsonValue v when v.TryGetValue<string>(out var s) => s,
            JsonValue v => v.ToJsonString(),
            _ => n.ToJsonString(),
        };

        public async Task CompleteAsync(CancellationToken ct)
        {
            if (_headerPending && o.HasHeader && _columns is not null) await _w.WriteLineAsync(string.Join(o.Delimiter, _columns.Select(c => CsvEscape(c, o.Delimiter, o.SafeForSpreadsheets))));
            await _w.FlushAsync(ct);
        }

        public ValueTask DisposeAsync() => _w.DisposeAsync();
    }

    private sealed class JsonLinesWriter(Stream output) : IRecordWriter
    {
        private readonly StreamWriter _w = new(output, new UTF8Encoding(false), 64 * 1024, leaveOpen: true) { NewLine = "\n" };
        public Task WriteAsync(JsonObject row, CancellationToken ct) => _w.WriteLineAsync(row.ToJsonString());
        public Task CompleteAsync(CancellationToken ct) => _w.FlushAsync(ct);
        public ValueTask DisposeAsync() => _w.DisposeAsync();
    }

    private sealed class JsonArrayWriter : IRecordWriter
    {
        private readonly StreamWriter _w;
        private bool _first = true;
        public JsonArrayWriter(Stream output) { _w = new StreamWriter(output, new UTF8Encoding(false), 64 * 1024, leaveOpen: true); _w.Write('['); }

        public async Task WriteAsync(JsonObject row, CancellationToken ct)
        {
            if (!_first) await _w.WriteAsync(',');
            _first = false;
            await _w.WriteAsync(row.ToJsonString());
        }

        public async Task CompleteAsync(CancellationToken ct) { await _w.WriteAsync(']'); await _w.FlushAsync(ct); }
        public ValueTask DisposeAsync() => _w.DisposeAsync();
    }
}
