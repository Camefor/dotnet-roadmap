namespace AsyncSnapshotPipelineDemo;

public sealed record RawEvent(
    string Source,
    string EntityId,
    DateTimeOffset OccurredAt,
    decimal Value,
    IReadOnlyDictionary<string, string> Attributes)
{
    /// <summary>模拟畸形报文的标记属性：携带它的事件会在加工阶段触发异常，用于演示死信链路。</summary>
    public const string PoisonedAttribute = "__poisoned";
}

public sealed record ProcessedSnapshot(
    string EntityId,
    decimal Value,
    decimal Delta,
    DateTimeOffset ObservedAt,
    string Source,
    string State);

public sealed record StorageEntry(string Key, ProcessedSnapshot Value);

/// <summary>死信记录：失败阶段、原因、原始事件与发生时间。</summary>
public sealed record DeadLetterRecord(
    string Stage,
    string Reason,
    RawEvent Payload,
    DateTimeOffset FailedAt);

public interface IEventSource
{
    string Name { get; }

    int Priority { get; }

    IAsyncEnumerable<RawEvent> ReadAsync(CancellationToken cancellationToken);
}
