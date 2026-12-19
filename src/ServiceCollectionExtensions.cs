using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Bedrock;
using Ferry.Data;
using Metronome;

namespace Ferry;

public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers Ferry and its background worker. Requires Bedrock (tenant context), Mesh and Weave (<c>AddWeave</c>). Job state and files default to in-memory;
    /// use <see cref="AddFerryBedrockData"/> and <see cref="AddFerrySiloFiles"/> for durable storage. Register sinks/sources with <see cref="AddImportSink{T}"/> / <see cref="AddExportSource{T}"/>.
    /// </summary>
    public static IServiceCollection AddFerry(this IServiceCollection services, Action<FerryOptions>? configure = null)
    {
        var o = services.AddOptions<FerryOptions>();
        if (configure is not null) o.Configure(configure);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<FerryOptions>, FerryOptionsValidator>());
        services.AddOptionsWithValidateOnStart<FerryOptions>();

        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<IFerryStore, InMemoryFerryStore>();
        services.TryAddSingleton<IFerryFileStore, InMemoryFerryFileStore>();
        services.TryAddSingleton<ChannelFerryQueue>();
        services.TryAddSingleton<IFerryQueue>(sp => sp.GetRequiredService<ChannelFerryQueue>());
        services.TryAddSingleton<FerryEngine>();
        services.TryAddSingleton<IFerry>(sp => sp.GetRequiredService<FerryEngine>());
        services.TryAddSingleton<IFerryReader, FerryReader>();
        services.AddHostedService<FerryWorker>();
        return services;
    }

    public static IServiceCollection AddFerryBedrockData(this IServiceCollection services)
    {
        services.AddBedrockDbContext<FerryDb>();
        services.TryAddSingleton<IFerryDbFactory, BedrockFerryDbFactory>();
        services.RemoveAll<IFerryStore>();
        services.AddSingleton<IFerryStore, EfFerryStore>();
        return services;
    }

    /// <summary>Stores inputs, exports and error reports in Silo. Requires <c>AddSilo</c>.</summary>
    public static IServiceCollection AddFerrySiloFiles(this IServiceCollection services)
    {
        services.RemoveAll<IFerryFileStore>();
        services.AddSingleton<IFerryFileStore, SiloFerryFileStore>();
        return services;
    }

    public static IServiceCollection AddImportSink<T>(this IServiceCollection services) where T : class, IImportSink => services.AddSingleton<IImportSink, T>();
    public static IServiceCollection AddExportSource<T>(this IServiceCollection services) where T : class, IExportSource => services.AddSingleton<IExportSource, T>();

    /// <summary>Starts an import on a schedule (Metronome). <paramref name="build"/> returns the request (e.g. after fetching a file) or null to skip this run. Runs in <paramref name="tenantId"/>.</summary>
    public static IServiceCollection AddScheduledImport(this IServiceCollection services, string jobName, string cron, string tenantId, Func<IServiceProvider, CancellationToken, Task<ImportRequest?>> build)
        => services.AddScheduledJob("ferry:" + jobName, cron, async (ctx, ct) =>
        {
            using var _ = ctx.Services.GetRequiredService<ITenantContextAccessor>().Use(tenantId);
            if (await build(ctx.Services, ct) is { } request) await ctx.Services.GetRequiredService<IFerry>().StartImportAsync(request, ct);
        });

    public static IServiceCollection AddScheduledExport(this IServiceCollection services, string jobName, string cron, string tenantId, Func<IServiceProvider, CancellationToken, Task<ExportRequest?>> build)
        => services.AddScheduledJob("ferry:" + jobName, cron, async (ctx, ct) =>
        {
            using var _ = ctx.Services.GetRequiredService<ITenantContextAccessor>().Use(tenantId);
            if (await build(ctx.Services, ct) is { } request) await ctx.Services.GetRequiredService<IFerry>().StartExportAsync(request, ct);
        });

    /// <summary>A Metronome job that picks up jobs orphaned by a crashed instance (every 5 minutes).</summary>
    public static IServiceCollection AddFerryRecoveryJob(this IServiceCollection services)
        => services.AddScheduledJob("ferry:recover", "*/5 * * * *", async (ctx, ct) => await ctx.Services.GetRequiredService<FerryEngine>().RecoverAsync(ct));
}
