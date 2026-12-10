using System.Threading.Channels;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AsyncSnapshotPipelineDemo;

/// <summary>
/// 指标汇报：周期性输出各环节队列深度与计数器。
/// 队列深度是背压/丢弃的先行指标；丢弃计数让「保最新值」策略的代价始终可见，
/// 而不是等出了问题才发现「原来一直在静默丢数据」。
/// </summary>
public sealed class MetricsReporterService(
    PipelineMetrics metrics,
    Channel<RawEvent> inputChannel,
    BatchedSnapshotStore store,
    IOptions<PipelineOptions> options,
    ILogger<MetricsReporterService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(options.Value.MetricsIntervalSeconds));

        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            logger.LogInformation(
                "pipeline 指标：rawQueue={RawQueueDepth} storeQueue={StoreQueueDepth} processed={Processed} " +
                "deadLetters={DeadLetters} dropped(candidates={DroppedCandidates},raw={DroppedRaw},partitions={DroppedPartitions},store={DroppedStore}) " +
                "flushed(batches={FlushedBatches},entries={FlushedEntries},avgMs={AvgFlushMs:F2},lastMs={LastFlushMs})",
                inputChannel.Reader.Count,
                store.PendingCount,
                metrics.Processed,
                metrics.DeadLettered,
                metrics.CandidatesDropped,
                metrics.RawDropped,
                metrics.PartitionDropped,
                metrics.StoreDropped,
                metrics.FlushedBatches,
                metrics.FlushedEntries,
                metrics.AverageFlushMs,
                metrics.LastFlushMs);
        }
    }
}
