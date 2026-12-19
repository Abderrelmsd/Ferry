using System.Runtime.CompilerServices;
using System.Text.Json.Nodes;

namespace Ferry;

internal sealed class FerryReader : IFerryReader
{
    public async Task<FilePreview> PreviewAsync(Stream input, DataFormat format, CsvOptions? csv = null, int rows = 20, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(input);
        rows = Math.Clamp(rows, 1, 1000);
        var columns = new List<string>();
        var data = new List<JsonObject>();
        var errors = new List<RowError>();
        var more = false;
        await foreach (var record in RecordReaders.Read(format, input, csv ?? new CsvOptions(), cancellationToken))
        {
            if (data.Count + errors.Count >= rows)
            {
                more = true;
                break;
            }

            if (record.ParseError is not null)
            {
                errors.Add(new RowError(record.RowNumber, record.ParseError));
                continue;
            }

            foreach (var key in record.Data!.Select(p => p.Key).Where(k => !columns.Contains(k, StringComparer.Ordinal))) columns.Add(key);
            data.Add(record.Data);
        }

        return new FilePreview(columns, data, errors, more);
    }

    public async IAsyncEnumerable<(long RowNumber, JsonObject? Data, string? Error)> ReadAsync(Stream input, DataFormat format, CsvOptions? csv = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(input);
        await foreach (var record in RecordReaders.Read(format, input, csv ?? new CsvOptions(), cancellationToken))
            yield return (record.RowNumber, record.Data, record.ParseError);
    }
}
