using System.Threading.Channels;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AsyncSnapshotPipelineDemo;

/// <summary>
/// 死信契约（不可丢路径）：加工失败的原始事件从这里进入死信通道。
/// 与「可丢通道」的本质差别：本通道满时是背压（Wait）而不是丢弃——
/// 行情快照可以「保最新值」丢旧数据，但失败事件丢了就再也查不回来了。
/// </summary>
public interface IDeadLetterSink
{
    ValueTask WriteAsync(DeadLetterRecord record, CancellationToken cancellationToken);

    /// <summary>宣告不会再有死信（由加工阶段在排干后调用）。</summary>
    void Complete();

    int Count { get; }
}

/// <summary>
/// 死信消费者：把失败事件逐条落日志并计数（demo 中以「日志 + 计数」代替持久化死信队列，
/// 真实场景应落到独立的死信 Topic / 表，供人工复核与重放）。
/// 本类同时是 IHostedService，随宿主启动与收尾。
/// </summary>
public sealed class DeadLetterService(
    IOptions<DeadLetterOptions> options,
    PipelineMetrics metrics,
    ILogger<DeadLetterService> logger) : BackgroundService, IDeadLetterSink
{
    private readonly Channel<DeadLetterRecord> _channel = Channel.CreateBounded<DeadLetterRecord>(
        new BoundedChannelOptions(options.Value.Capacity)
        {
            // 与上游的 DropOldest 相反：死信语义上不可丢，通道满时背压生产者。
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = false
        });

    /// <summary>失效事件总数由加工阶段在捕获点记录到指标，这里直接复用，避免双份计数。</summary>
    public int Count => (int)metrics.DeadLettered;

    public ValueTask WriteAsync(DeadLetterRecord record, CancellationToken cancellationToken)
        => _channel.Writer.WriteAsync(record, cancellationToken);

    public void Complete() => _channel.Writer.TryComplete();

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await foreach (var record in _channel.Reader.ReadAllAsync())
        {
            logger.LogWarning(
                "死信入队：stage={Stage} reason={Reason} source={Source} entity={EntityId} failedAt={FailedAt}",
                record.Stage, record.Reason, record.Payload.Source, record.Payload.EntityId, record.FailedAt);
        }

        logger.LogInformation("死信阶段结束：共捕获 {Count} 条", Count);
    }
}
