using System.Threading.Channels;

namespace AsyncSnapshotPipelineDemo;

public sealed class SnapshotProcessor(int partitionCount, AsyncBatchStore store)
{
    private readonly int _partitionCount = partitionCount;
    private readonly AsyncBatchStore _store = store;

    public async Task RunAsync(ChannelReader<RawEvent> input, CancellationToken cancellationToken)
    {
        var partitions = Enumerable.Range(0, _partitionCount)
            .Select(_ => Channel.CreateBounded<RawEvent>(new BoundedChannelOptions(128)
            {
                FullMode = BoundedChannelFullMode.DropOldest,
                SingleReader = true,
                SingleWriter = false
            }))
            .ToArray();

        // Select(...).ToArray() 里的 ToArray() 是必须的。Select 是惰性的，如果不ToArray() / 不枚举，
        // ConsumePartitionAsync 根本不会被调用；ToArray() 强制枚举，把 3 个消费者全部启动，然后收集成 Task[]。
        var consumers = partitions.Select((partition, index) => ConsumePartitionAsync(
            partition.Reader, index, cancellationToken)).ToArray();

        // 无锁并发队列partitions分区通道
        await foreach (var item in input.ReadAllAsync(cancellationToken))
        {
            var partition = (item.EntityId.GetHashCode() & int.MaxValue) % _partitionCount;
            await partitions[partition].Writer.WriteAsync(item, cancellationToken);
        }

        foreach (var partition in partitions)
        {
            partition.Writer.TryComplete();
        }

        await Task.WhenAll(consumers);
    }

    /// <summary>
    /// 模拟消费者处理数据，暴露只读的Reader端（封装写入权）
    /// </summary>
    /// <param name="input"></param>
    /// <param name="partition"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    private async Task ConsumePartitionAsync(
        ChannelReader<RawEvent> input,
        int partition,
        CancellationToken cancellationToken)
    {
        var previousValues = new Dictionary<string, decimal>();
        await foreach (var item in input.ReadAllAsync(cancellationToken))
        {
            previousValues.TryGetValue(item.EntityId, out var previous);
            var delta = item.Value - previous;
            previousValues[item.EntityId] = item.Value;

            var state = delta switch
            {
                > 20 => "surge",
                < -20 => "drop",
                _ => "steady"
            };

            await _store.EnqueueAsync(new StorageEntry(
                $"snapshot:{item.EntityId}",
                new ProcessedSnapshot(item.EntityId, item.Value, delta, item.OccurredAt, item.Source, state),
                300), cancellationToken);

            if (item.Attributes.TryGetValue("format", out var format) && format == "demo")
            {
                Console.WriteLine($"processor partition={partition}, entity={item.EntityId}, state={state}");
            }
        }
    }
}
