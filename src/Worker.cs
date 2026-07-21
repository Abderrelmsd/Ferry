using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Bedrock;

namespace Ferry;

internal interface IFerryQueue
{
    ValueTask EnqueueAsync(string tenantId, Guid jobId, CancellationToken ct);
}

/// <summary>In-process queue drained by <see cref="FerryWorker"/>. Durability comes from the job store: unfinished jobs are re-enqueued by recovery.</summary>
internal sealed class ChannelFerryQueue : IFerryQueue
{
    public Channel<(string Tenant, Guid Job)> Channel { get; } = System.Threading.Channels.Channel.CreateUnbounded<(string, Guid)>();
    public ValueTask EnqueueAsync(string tenantId, Guid jobId, CancellationToken ct) => Channel.Writer.WriteAsync((tenantId, jobId), ct);
}

internal sealed class FerryWorker(ChannelFerryQueue queue, FerryEngine engine, ITenantContextAccessor tenants, IOptions<FerryOptions> options, ILogger<FerryWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (options.Value.RecoverOnStartup)
        {
            try { var n = await engine.RecoverAsync(stoppingToken); if (n > 0) logger.LogInformation("Recovering {Count} unfinished ferry job(s)", n); }
            catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogError(ex, "Ferry recovery failed"); }
        }
        var consumers = Enumerable.Range(0, options.Value.MaxConcurrentJobs).Select(_ => Consume(stoppingToken)).ToArray();
        await Task.WhenAll(consumers);
    }

    private async Task Consume(CancellationToken ct)
    {
        try
        {
            await foreach (var (tenant, jobId) in queue.Channel.Reader.ReadAllAsync(ct))
            {
                try
                {
                    using var _ = tenants.Use(tenant);
                    await engine.ExecuteAsync(jobId, ct);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested) { return; }
                catch (Exception ex) { logger.LogError(ex, "Ferry job {Job} crashed the runner", jobId); }
            }
        }
        catch (OperationCanceledException) { }
    }
}
