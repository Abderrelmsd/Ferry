using System.Text;

namespace Ferry;

/// <summary>
/// Reads a whole CSV text people uploaded (RFC 4180), leniently: a header row, then data rows as they are (a short row stays
/// short); the separator is the one of comma, semicolon and tab that the header uses most (spreadsheets set to some languages
/// export semicolons); quoted fields may hold separators, doubled quotes and line breaks; unquoted fields are trimmed; a byte
/// order mark and blank lines are ignored. For streams of records with strict columns, use <see cref="IFerryReader"/>.
/// </summary>
public static class CsvText
{
    /// <summary>A header row and the data rows.</summary>
    public sealed record Table(IReadOnlyList<string> Headers, IReadOnlyList<IReadOnlyList<string>> Rows);

    public static Table Read(string text)
    {
        ArgumentNullException.ThrowIfNull(text);
        if (text.Length > 0 && text[0] == '﻿')
        {
            text = text[1..];
        }

        var separator = Separator(text);
        var records = new List<List<string>>();
        var record = new List<string>();
        var field = new StringBuilder();
        var quoted = false;
        var fieldStarted = false;

        void EndField()
        {
            record.Add(field.ToString().Trim());
            field.Clear();
            fieldStarted = false;
        }

        void EndRecord()
        {
            EndField();
            if (record.Any(f => f.Length > 0))
            {
                records.Add(record);
            }

            record = [];
        }

        for (var i = 0; i < text.Length; i++)
        {
            var c = text[i];
            if (quoted)
            {
                if (c == '"' && i + 1 < text.Length && text[i + 1] == '"')
                {
                    field.Append('"');
                    i++;
                }
                else if (c == '"')
                {
                    quoted = false;
                }
                else
                {
                    field.Append(c);
                }
            }
            else if (c == '"' && !fieldStarted)
            {
                quoted = true;
                fieldStarted = true;
            }
            else if (c == separator)
            {
                EndField();
            }
            else if (c is '\r' or '\n')
            {
                if (c == '\r' && i + 1 < text.Length && text[i + 1] == '\n')
                {
                    i++;
                }

                EndRecord();
            }
            else if (!char.IsWhiteSpace(c) || fieldStarted || field.Length > 0)
            {
                field.Append(c);
                fieldStarted = true;
            }
        }

        if (field.Length > 0 || record.Count > 0 || fieldStarted)
        {
            EndRecord();
        }

        if (records.Count == 0)
        {
            return new Table([], []);
        }

        var headers = records[0];
        return new Table(headers, [.. records.Skip(1).Select(r => (IReadOnlyList<string>)r)]);
    }

    private static char Separator(string text)
    {
        var counts = new Dictionary<char, int> { [','] = 0, [';'] = 0, ['\t'] = 0 };
        var quoted = false;
        foreach (var c in text)
        {
            if (c == '"')
            {
                quoted = !quoted;
            }
            else if (!quoted && c is '\r' or '\n')
            {
                break;
            }
            else if (!quoted && counts.ContainsKey(c))
            {
                counts[c]++;
            }
        }

        return counts.OrderByDescending(p => p.Value).ThenBy(p => p.Key == ',' ? 0 : 1).First().Key;
    }
}
