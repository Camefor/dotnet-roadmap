namespace AsyncSnapshotPipelineDemo;

/// <summary>
/// 流水线全局配置（对应 appsettings.json 的 "Pipeline" 节）。
/// </summary>
public sealed class PipelineOptions
{
    public const string SectionName = "Pipeline";

    /// <summary>演示运行时长（秒）。到期后模拟外部停机信号触发优雅停机；0 表示不限时长，由 Ctrl+C 停机。</summary>
    public int RunSeconds { get; set; } = 30;

    /// <summary>指标汇报间隔（秒）。</summary>
    public int MetricsIntervalSeconds { get; set; } = 5;

    /// <summary>接入阶段 → 处理阶段之间边界通道（input）的容量。</summary>
    public int RawChannelCapacity { get; set; } = 256;
}

/// <summary>
/// 单个数据源的配置（appsettings.json 的 "Sources" 数组元素）。
/// </summary>
public sealed class SourceOptions
{
    public string Name { get; set; } = string.Empty;

    public int Priority { get; set; } = 50;

    public int Seed { get; set; } = 1;

    /// <summary>模拟畸形报文的比例（%），用于演示死信链路；0 表示不产生。</summary>
    public int PoisonRatePercent { get; set; } = 2;

    /// <summary>模拟故障静默的周期（秒），0 表示不模拟。用于演示「主源静默 → 备用源接管」。</summary>
    public int OutageEverySeconds { get; set; }

    /// <summary>每次故障静默的持续时长（秒），需小于 OutageEverySeconds。</summary>
    public int OutageSeconds { get; set; }
}

/// <summary>
/// 接入（汇聚 + 择优）阶段配置（对应 appsettings.json 的 "SourceStage" 节）。
/// </summary>
public sealed class SourceStageOptions
{
    public const string SectionName = "SourceStage";

    /// <summary>多来源汇聚通道（candidates）的容量，DropOldest。</summary>
    public int CandidateChannelCapacity { get; set; } = 256;

    /// <summary>来源新鲜度窗口（秒）：最近 N 秒内出现过的事件来源才参与优先级择优。</summary>
    public int FreshnessSeconds { get; set; } = 2;
}

/// <summary>
/// 加工阶段配置（对应 appsettings.json 的 "ProcessorStage" 节）。
/// </summary>
public sealed class ProcessorStageOptions
{
    public const string SectionName = "ProcessorStage";

    /// <summary>分区数。同一 EntityId 恒落同一分区，换分区数会改变路由结果。</summary>
    public int PartitionCount { get; set; } = 3;

    /// <summary>各分区通道容量，DropOldest。</summary>
    public int PartitionCapacity { get; set; } = 128;
}

/// <summary>
/// 存储阶段配置（对应 appsettings.json 的 "StoreStage" 节）。
/// </summary>
public sealed class StoreStageOptions
{
    public const string SectionName = "StoreStage";

    public int PartitionCount { get; set; } = 3;

    /// <summary>各存储分区通道容量，DropOldest（保最新值语义下允许丢弃旧条目）。</summary>
    public int PartitionCapacity { get; set; } = 256;

    /// <summary>单批最大条数，达到即刷。</summary>
    public int MaxBatchSize { get; set; } = 20;

    /// <summary>兜底刷新间隔（秒）：距上次刷新超过该时长且批内有数据时刷。</summary>
    public int FlushIntervalSeconds { get; set; } = 10;
}

/// <summary>
/// 死信阶段配置（对应 appsettings.json 的 "DeadLetter" 节）。
/// </summary>
public sealed class DeadLetterOptions
{
    public const string SectionName = "DeadLetter";

    /// <summary>死信通道容量。满时背压（Wait）而不是丢弃——死信语义上不可丢。</summary>
    public int Capacity { get; set; } = 256;
}
