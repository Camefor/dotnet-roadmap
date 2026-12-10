using System.Collections.Concurrent;
using System.Diagnostics;
using System.Threading.Channels;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AsyncSnapshotPipelineDemo;

/// <summary>
/// 存储契约：接收快照条目（写入侧），并在任意时刻提供只读快照（读取侧）。
/// 真实实现可替换为 Redis Pipeline / 其他 KV 客户端，加工链路无需改动。
/// </summary>
public interface ISnapshotStore
{
    ValueTask WriteAsync(StorageEntry entry, CancellationToken cancellationToken);

    /// <summary>宣告不会再有写入（由加工阶段在排干后调用），分区消费者据此收尾并做最后一次 flush。</summary>
    void Complete();

    IReadOnlyDictionary<string, ProcessedSnapshot> Snapshot();
}

/// <summary>
/// 攒批存储实现：按 Key 分区 → 同批同 Key 去重保留最后值 → 达到批量或超时后一次性落库。
/// 落库目标目前是进程内 ConcurrentDictionary（模拟 Redis / KV 适配器）；
/// 替换点：FlushAsync 中的写入步骤换成真实 KV 的批量写 API 即可。
/// 本类同时是 IHostedService：分区消费者随宿主启动，随宿主停机排干。
/// </summary>
public sealed class BatchedSnapshotStore(
    IOptions<StoreStageOptions> options,
    PipelineMetrics metrics,
    ILogger<BatchedSnapshotStore> logger) : BackgroundService, ISnapshotStore
{
    private readonly StoreStageOptions _options = options.Value;

    private readonly Channel<StorageEntry>[] _partitions = Enumerable
        .Range(0, options.Value.PartitionCount)
        .Select(_ => Channel.CreateBounded<StorageEntry>(
            new BoundedChannelOptions(options.Value.PartitionCapacity)
            {
                FullMode = BoundedChannelFullMode.DropOldest,
                SingleReader = true,
                SingleWriter = false
            },
            _ => metrics.RecordStoreDropped()))
        .ToArray();

    private readonly ConcurrentDictionary<string, ProcessedSnapshot> _values = new();

    public int Count => _values.Count;

    /// <summary>各分区通道积压总量（监控用：背压与丢弃风险的先行指标）。</summary>
    public int PendingCount => _partitions.Sum(partition => partition.Reader.Count);

    public ValueTask WriteAsync(StorageEntry entry, CancellationToken cancellationToken)
    {
        var partition = (entry.Key.GetHashCode() & int.MaxValue) % _partitions.Length;
        return _partitions[partition].Writer.WriteAsync(entry, cancellationToken);
    }

    public void Complete()
    {
        foreach (var partition in _partitions)
        {
            partition.Writer.TryComplete();
        }
    }

    /// <summary>返回只读副本：调用方看到的是某一时刻的一致视图，也无法反向修改内部状态。</summary>
    public IReadOnlyDictionary<string, ProcessedSnapshot> Snapshot()
        => new Dictionary<string, ProcessedSnapshot>(_values);

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // 存储是管线终点：不观察停机令牌，必须把加工阶段交来的数据排干、做完最后一次 flush
        // 才能退出；上游异常挂死时由 Host 的 ShutdownTimeout 兜底告警。
        logger.LogInformation("存储阶段启动：partitions={Partitions}", _partitions.Length);
        return Task.WhenAll(_partitions.Select((_, index) => ConsumePartitionAsync(index)));
    }

    private async Task ConsumePartitionAsync(int partition)
    {
        var reader = _partitions[partition].Reader;
        var batch = new Dictionary<string, StorageEntry>();
        var readCount = 0;
        var lastFlush = DateTimeOffset.UtcNow;

        while (await reader.WaitToReadAsync())
        {
            while (reader.TryRead(out var entry))
            {
                // 同一批次相同 Key 只保留最后值，减少无意义的存储写入。(随业务逻辑定)
                // 注意：触发刷新的阈值按「入批条数」计，而不是按去重后的 Key 数——
                // 实体键复用时（item-00..04 只有 5 个键），按 Key 数计会永远够不到批量阈值，
                // 「N 条一批」会静默退化成「仅超时刷新」。
                batch[entry.Key] = entry;
                readCount++;
                if (readCount >= _options.MaxBatchSize)
                {
                    await FlushAsync(batch, readCount);
                    readCount = 0;
                    lastFlush = DateTimeOffset.UtcNow;
                }
            }

            if (readCount > 0
                && DateTimeOffset.UtcNow - lastFlush >= TimeSpan.FromSeconds(_options.FlushIntervalSeconds))
            {
                await FlushAsync(batch, readCount);
                readCount = 0;
                lastFlush = DateTimeOffset.UtcNow;
            }
        }

        if (readCount > 0)
        {
            await FlushAsync(batch, readCount);
        }

        logger.LogInformation("存储分区 partition={Partition} 停止", partition);
    }

    private Task FlushAsync(Dictionary<string, StorageEntry> batch, int readCount)
    {
        // 计时只覆盖「落库」这一步，用于观察存储端压力；替换为真实 KV 批量写后依然有效。
        var stopwatch = Stopwatch.StartNew();
        foreach (var entry in batch.Values)
        {
            _values[entry.Key] = entry.Value;
        }

        stopwatch.Stop();
        metrics.RecordFlush(stopwatch.ElapsedMilliseconds, batch.Count);

        logger.LogDebug(
            "store batch flushed size={Written} dedupedFrom={Read} elapsedMs={ElapsedMs}",
            batch.Count, readCount, stopwatch.ElapsedMilliseconds);
        batch.Clear();
        return Task.CompletedTask;
    }
}
