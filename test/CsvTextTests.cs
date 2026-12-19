using System.Text;
using FsCheck;
using FsCheck.Fluent;
using Shouldly;

namespace Ferry.Tests;

public sealed class CsvTextTests
{
    [Fact]
    public void Semicolons_quotes_line_breaks_and_a_byte_order_mark_are_read()
    {
        var table = CsvText.Read("﻿Nimi;Registrikood;Aadress\r\n\"Kask & Partnerid OÜ\";12345678;\"Narva mnt 5;\r\nTallinn\"\r\n\r\n\"Baltic \"\"Retail\"\" AS\";;\n");

        table.Headers.ShouldBe(["Nimi", "Registrikood", "Aadress"]);
        table.Rows.Count.ShouldBe(2);
        table.Rows[0].ShouldBe(["Kask & Partnerid OÜ", "12345678", "Narva mnt 5;\r\nTallinn"]);
        table.Rows[1].ShouldBe(["Baltic \"Retail\" AS", "", ""]);
    }

    [Fact]
    public void The_separator_is_the_one_the_header_uses_most()
    {
        CsvText.Read("name,country\nAino OÜ,EE").Rows[0].ShouldBe(["Aino OÜ", "EE"]);
        CsvText.Read("name\tprice\nWidget\t1,50").Rows[0].ShouldBe(["Widget", "1,50"]);
        CsvText.Read("\"a,b\";c\n1;2").Headers.ShouldBe(["a,b", "c"]);
    }

    [Fact]
    public void An_empty_file_has_no_headers() => CsvText.Read("\r\n  \n").Headers.ShouldBeEmpty();

    [Fact]
    public void Written_fields_read_back_the_same() =>
        Prop.ForAll(
                Gen.ArrayOf(Gen.ArrayOf(Gen.Elements("a", "b", ";", ",", "\"", " x", "\n", "ü", "1.5")).Select(parts => string.Concat(parts).Trim()))
                    .Where(row => row.Length is >= 1 and <= 6).ToArbitrary(),
                Gen.Choose(1, 5).ToArbitrary(),
                (fields, rows) =>
                {
                    var header = string.Join(";", fields.Select((_, i) => "h" + i));
                    var line = string.Join(";", fields.Select(f => "\"" + f.Replace("\"", "\"\"", StringComparison.Ordinal) + "\""));
                    var text = new StringBuilder(header);
                    for (var i = 0; i < rows; i++)
                    {
                        text.Append("\r\n").Append(line);
                    }

                    var table = CsvText.Read(text.ToString());
                    return fields.All(f => f.Length == 0)
                        ? table.Rows.Count == 0
                        : table.Rows.Count == rows && table.Rows.All(r => r.SequenceEqual(fields));
                })
            .QuickCheckThrowOnFailure();
}
