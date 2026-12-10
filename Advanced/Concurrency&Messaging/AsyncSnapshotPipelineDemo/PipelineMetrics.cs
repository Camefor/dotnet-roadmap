namespace AsyncSnapshotPipelineDemo;

/// <summary>
/// 流水线运行指标（进程内计数）。
/// 丢弃计数让「可丢通道」的丢数据行为可观测，而不是静默发生——
/// 行情类系统上线前必须能回答：「丢了多少、丢在哪一段、刷新延迟多高」。
/// </summary>
public sealed class PipelineMetrics
{
    private long _candidatesDropped;
    private long _rawDropped;
    private long _partitionDropped;
    private long _storeDropped;
    private long _processed;
    private long _deadLettered;
    private long _flushedBatches;
    private long _flushedEntries;
    private long _flushElapsedMs;
    private long _lastFlushMs;

    public void RecordCandidatesDropped() => Interlocked.Increment(ref _candidatesDropped);

    public void RecordRawDropped() => Interlocked.Increment(ref _rawDropped);

    public void RecordPartitionDropped() => Interlocked.Increment(ref _partitionDropped);

    public void RecordStoreDropped() => Interlocked.Increment(ref _storeDropped);

    public void RecordProcessed() => Interlocked.Increment(ref _processed);

    public void RecordDeadLettered() => Interlocked.Increment(ref _deadLettered);

    /// <summary>记录一次批量落库：条数 + 耗时（毫秒）。平均/最近耗时用于观察存储端压力。</summary>
    public void RecordFlush(long elapsedMs, int entries)
    {
        Interlocked.Increment(ref _flushedBatches);
        Interlocked.Add(ref _flushedEntries, entries);
        Interlocked.Add(ref _flushElapsedMs, elapsedMs);
        Volatile.Write(ref _lastFlushMs, elapsedMs);
    }

    public long CandidatesDropped => Interlocked.Read(ref _candidatesDropped);

    public long RawDropped => Interlocked.Read(ref _rawDropped);

    public long PartitionDropped => Interlocked.Read(ref _partitionDropped);

    public long StoreDropped => Interlocked.Read(ref _storeDropped);

    public long DroppedTotal => CandidatesDropped + RawDropped + PartitionDropped + StoreDropped;

    public long Processed => Interlocked.Read(ref _processed);

    public long DeadLettered => Interlocked.Read(ref _deadLettered);

    public long FlushedBatches => Interlocked.Read(ref _flushedBatches);

    public long FlushedEntries => Interlocked.Read(ref _flushedEntries);

    public long LastFlushMs => Interlocked.Read(ref _lastFlushMs);

    public double AverageFlushMs
    {
        get
        {
            var batches = Interlocked.Read(ref _flushedBatches);
            return batches == 0 ? 0 : (double)Interlocked.Read(ref _flushElapsedMs) / batches;
        }
    }
}
