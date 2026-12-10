using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging;

namespace AsyncSnapshotPipelineDemo;

/// <summary>
/// 模拟数据源，抽象成生产者源源不断地产生 RawEvent（对应真实世界中的 MQ 消费、TCP/WebSocket 推送）。
/// 行为全部由 SourceOptions 驱动：种子保证可复现，PoisonRatePercent 演示死信，
/// OutageEverySeconds/OutageSeconds 演示「主源静默 → 备用源接管」。
/// </summary>
public sealed class GeneratedEventSource(SourceOptions options, ILogger<GeneratedEventSource> logger) : IEventSource
{
    public string Name { get; } = options.Name;

    public int Priority { get; } = options.Priority;

    /// <summary>
    /// 无限产出事件流（模拟实时行情长连接：正常运行时没有「读完」这一刻）。
    /// EntityId 只用 item-00..item-04 五个固定值，让「同键收敛、delta 递推、
    /// 分区局部性、同分区内无需加锁」在演示中真实发生。
    /// </summary>
    public async IAsyncEnumerable<RawEvent> ReadAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var random = new Random(options.Seed);
        var startedAt = DateTimeOffset.UtcNow;
        var outageActive = false;

        for (var index = 0; ; index++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            // 模拟周期性故障静默：静默期内不产出事件，
            // 用于观察接入阶段的新鲜度窗口如何判定来源「不新鲜」并让低优先级来源接管。
            if (options.OutageEverySeconds > 0 && options.OutageSeconds > 0)
            {
                var phase = (DateTimeOffset.UtcNow - startedAt).TotalSeconds % options.OutageEverySeconds;
                if (phase < options.OutageSeconds)
                {
                    if (!outageActive)
                    {
                        outageActive = true;
                        logger.LogWarning("source={Source} 进入模拟故障静默（{Seconds} 秒）", Name, options.OutageSeconds);
                    }

                    await Task.Delay(TimeSpan.FromMilliseconds(200), cancellationToken);
                    continue;
                }

                if (outageActive)
                {
                    outageActive = false;
                    logger.LogInformation("source={Source} 故障静默结束，恢复产出", Name);
                }
            }

            // 模拟获取数据源的延迟
            await Task.Delay(TimeSpan.FromMilliseconds(5 + random.Next(30)), cancellationToken);

            // 模拟小比例畸形报文（反序列化失败 / 字段越界），用于演示死信链路
            var attributes = random.Next(100) < options.PoisonRatePercent
                ? new Dictionary<string, string> { ["format"] = "demo", [RawEvent.PoisonedAttribute] = "true" }
                : new Dictionary<string, string> { ["format"] = "demo" };

            yield return new RawEvent(
                Name,
                $"item-{index % 5:00}",
                DateTimeOffset.UtcNow,
                100 + random.Next(0, 80),
                attributes);
        }
    }
}
