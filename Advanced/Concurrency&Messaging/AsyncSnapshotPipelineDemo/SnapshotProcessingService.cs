using System.Threading.Channels;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AsyncSnapshotPipelineDemo;

/// <summary>
/// 加工阶段：从 input 通道读取原始事件，按 EntityId 哈希分区并行加工
/// （delta → state → ProcessedSnapshot），再交给 ISnapshotStore 攒批落库。
/// 单条事件加工失败不杀死管线：路由到死信通道（不可丢语义），继续处理后续事件。
/// 停机语义：不以停机令牌中止读取——停机时把已缓冲的数据排干，而不是立刻放弃。
/// </summary>
public sealed class SnapshotProcessingService(
    ChannelReader<RawEvent> input,
    ISnapshotStore store,
    IDeadLetterSink deadLetters,
    IOptions<ProcessorStageOptions> options,
    PipelineMetrics metrics,
    ILogger<SnapshotProcessingService> logger) : BackgroundService
{
    private readonly ProcessorStageOptions _options = options.Value;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // stoppingToken 在此阶段故意不参与读取循环：停机语义是「把已有数据排干」，
        // 而不是「立刻停手」。上游 SourceIngestionService 完成 input 通道后，
        // 本循环自然读到结束；若上游异常挂死，由 Host 的 ShutdownTimeout 兜底告警。
        var partitions = Enumerable.Range(0, _options.PartitionCount)
            .Select(_ => Channel.CreateBounded<RawEvent>(
                new BoundedChannelOptions(_options.PartitionCapacity)
                {
                    FullMode = BoundedChannelFullMode.DropOldest,
                    SingleReader = true,
                    SingleWriter = false
                },
                _ => metrics.RecordPartitionDropped()))
            .ToArray();

        // Select(...).ToArray() 里的 ToArray() 是必须的。Select 是惰性的，如果不ToArray() / 不枚举，
        // ConsumePartitionAsync 根本不会被调用；ToArray() 强制枚举，把 N 个消费者全部启动，然后收集成 Task[]。
        var consumers = partitions.Select((partition, index) => ConsumePartitionAsync(
            partition.Reader, index)).ToArray();

        try
        {
            // 无锁并发队列partitions分区通道
            await foreach (var item in input.ReadAllAsync())
            {
                var partition = (item.EntityId.GetHashCode() & int.MaxValue) % partitions.Length;
                await partitions[partition].Writer.WriteAsync(item);
            }
        }
        finally
        {
            // 收尾顺序：关闭分区通道 → 等消费者排干 → 宣告存储与死信写入结束。
            // 全部放进 finally，保证「正常结束、上游异常、本阶段异常」三条路径下游都能收到完成信号。
            foreach (var partition in partitions)
            {
                partition.Writer.TryComplete();
            }

            try
            {
                await Task.WhenAll(consumers);
            }
            catch (Exception exception)
            {
                logger.LogError(exception, "加工阶段分区消费者异常（不影响完成信号下发）");
            }
            finally
            {
                store.Complete();
                deadLetters.Complete();
            }
        }

        logger.LogInformation("加工阶段结束");
    }

    /// <summary>
    /// 分区消费者：加工数据并交给存储层。
    /// previousValues 是分区私有局部状态：同一 EntityId 永远落在同一分区、同一消费者里，因此无需锁。
    /// </summary>
    private async Task ConsumePartitionAsync(ChannelReader<RawEvent> input, int partition)
    {
        var previousValues = new Dictionary<string, decimal>();

        await foreach (var item in input.ReadAllAsync())
        {
            try
            {
                await ProcessEventAsync(item, previousValues, partition);
            }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                // 单条事件失败不杀管线：路由到死信（不可丢语义），继续处理后续事件。
                metrics.RecordDeadLettered();
                await deadLetters.WriteAsync(new DeadLetterRecord(
                    Stage: "processor",
                    Reason: exception.Message,
                    Payload: item,
                    FailedAt: DateTimeOffset.UtcNow), CancellationToken.None);
            }
        }

        logger.LogInformation("加工分区 partition={Partition} 停止", partition);
    }

    private async ValueTask ProcessEventAsync(
        RawEvent item,
        Dictionary<string, decimal> previousValues,
        int partition)
    {
        // 模拟反序列化 / 业务校验失败：畸形报文在生成端打标记，在这里「爆雷」，
        // 由上层 catch 送入死信。真实场景对应 JsonException、字段越界、必填缺失等。
        if (item.Attributes.TryGetValue(RawEvent.PoisonedAttribute, out var poisoned) && poisoned == "true")
        {
            throw new InvalidDataException($"畸形报文：entity={item.EntityId} 校验失败");
        }

        previousValues.TryGetValue(item.EntityId, out var previous);
        var delta = item.Value - previous;
        previousValues[item.EntityId] = item.Value;

        var state = delta switch
        {
            > 20 => "surge",
            < -20 => "drop",
            _ => "steady"
        };

        await store.WriteAsync(new StorageEntry(
            $"snapshot:{item.EntityId}",
            new ProcessedSnapshot(item.EntityId, item.Value, delta, item.OccurredAt, item.Source, state)),
            CancellationToken.None);

        metrics.RecordProcessed();

        logger.LogDebug(
            "processor partition={Partition} entity={EntityId} source={Source} value={Value} delta={Delta} state={State}",
            partition, item.EntityId, item.Source, item.Value, delta, state);
    }
}
