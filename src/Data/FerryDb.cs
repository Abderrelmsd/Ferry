using Microsoft.EntityFrameworkCore;
using Bedrock;

namespace Ferry.Data;

public class FerryJobRow : ITenantScoped
{
    public Guid Id { get; set; }
    public string TenantId { get; set; } = "";
    public FerryKind Kind { get; set; }
    public string Name { get; set; } = "";
    public FerryStatus Status { get; set; }
    public string RequestJson { get; set; } = "{}";
    public long RowsRead { get; set; }
    public long RowsSucceeded { get; set; }
    public long RowsFailed { get; set; }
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
}

public sealed class FerryDb(DbContextOptions<FerryDb> options, ITenantContext tenant) : BedrockDbContext(options, tenant)
{
    public DbSet<FerryJobRow> Jobs => Set<FerryJobRow>();

    protected override void OnModelCreating(ModelBuilder mb)
    {
        mb.Entity<FerryJobRow>(e =>
        {
            e.ToTable("ferry_jobs"); e.HasKey(x => x.Id);
            e.Property(x => x.Name).HasMaxLength(200); e.Property(x => x.Kind).HasConversion<int>(); e.Property(x => x.Status).HasConversion<int>();
            e.Property(x => x.OutputFile).HasMaxLength(300); e.Property(x => x.ErrorReportFile).HasMaxLength(300);
            e.Property(x => x.Rev).IsConcurrencyToken();
            e.HasIndex(x => new { x.TenantId, x.CreatedAt });
            e.HasIndex(x => new { x.Status, x.UpdatedAt });
        });
        base.OnModelCreating(mb);
    }

    public string GenerateSchemaScript() => this.GenerateScript();
}

public interface IFerryDbFactory
{
    FerryDb CreateTenant();
    /// <summary>Cross-tenant, for start-up recovery only.</summary>
    FerryDb CreateSystem();
}

internal sealed class BedrockFerryDbFactory(IBedrockDbContextFactory<FerryDb> inner, ITenantContextAccessor tenants) : IFerryDbFactory
{
    public FerryDb CreateTenant() => inner.CreateTenant();

    public FerryDb CreateSystem()
    {
        using var _ = tenants.UseSystem();
        return inner.CreateSystem();
    }
}
