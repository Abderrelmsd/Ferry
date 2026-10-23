using System.Text;
using ClosedXML.Excel;
using Mesh;
using Microsoft.Extensions.DependencyInjection;
using Weave;

namespace Ferry.Tests;

/// <summary>Reading files without a job: previews for an import screen, and XLSX workbooks.</summary>
public class ReaderTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static IFerryReader Reader()
    {
        var s = new ServiceCollection();
        s.AddLogging(); s.AddMesh(); s.AddWeave(); s.AddFerry();
        return s.BuildServiceProvider().GetRequiredService<IFerryReader>();
    }

    private static MemoryStream Text(string s) => new(Encoding.UTF8.GetBytes(s));

    [Fact]
    public async Task A_preview_shows_the_columns_the_first_rows_and_whether_there_is_more()
    {
        var preview = await Reader().PreviewAsync(Text("name,city\nAda,Tallinn\n\"Lovelace, Ada\",Tartu\nBroken\nGrace,Pärnu\n"), DataFormat.Csv, rows: 3, cancellationToken: Ct);

        Assert.Equal(["name", "city"], preview.Columns);
        Assert.Equal(["Ada", "Lovelace, Ada"], preview.Rows.Select(r => r["name"]!.GetValue<string>()));
        Assert.Equal(3, Assert.Single(preview.Errors).RowNumber);
        Assert.True(preview.HasMore);
        Assert.False((await Reader().PreviewAsync(Text("a\n1\n"), DataFormat.Csv, cancellationToken: Ct)).HasMore);
    }

    [Fact]
    public async Task A_workbooks_first_sheet_reads_like_a_csv_with_dates_and_numbers_in_plain_form()
    {
        using var workbook = new XLWorkbook();
        var sheet = workbook.AddWorksheet("Customers");
        sheet.Cell(1, 1).Value = "name"; sheet.Cell(1, 2).Value = "since"; sheet.Cell(1, 3).Value = "balance"; sheet.Cell(1, 4).Value = "vip";
        sheet.Cell(2, 1).Value = "Ada"; sheet.Cell(2, 2).Value = new DateTime(2026, 3, 15); sheet.Cell(2, 3).Value = 1234.5; sheet.Cell(2, 4).Value = true;
        sheet.Cell(4, 1).Value = "Grace"; // a blank row between is skipped
        var file = new MemoryStream();
        workbook.SaveAs(file);
        file.Position = 0;

        var rows = new List<(long, string?)>();
        await foreach (var (row, data, error) in Reader().ReadAsync(file, DataFormat.Xlsx, cancellationToken: Ct))
        {
            Assert.Null(error);
            rows.Add((row, data!["name"]!.GetValue<string>()));
            if (row == 1)
            {
                Assert.Equal("2026-03-15", data["since"]!.GetValue<string>());
                Assert.Equal("1234.5", data["balance"]!.GetValue<string>());
                Assert.Equal("true", data["vip"]!.GetValue<string>());
            }
        }

        Assert.Equal([(1L, "Ada"), (2L, "Grace")], rows);
    }

    [Fact]
    public async Task Bad_workbooks_fail_clearly() =>
        await Assert.ThrowsAsync<FerryException>(() => Reader().PreviewAsync(Text("not a workbook"), DataFormat.Xlsx, cancellationToken: Ct));
}
