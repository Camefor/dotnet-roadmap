using StackExchange.Redis;

namespace RedisLeaseFencingDemo;

/// <summary>
/// 教学用的共享状态：
/// Sequence 代表“本地工作进度”，WriterId/Epoch 用来观察到底是谁写入了 Redis。
/// </summary>
public sealed record DemoState(
    long Sequence,
    string WriterId,
    long Epoch,
    DateTimeOffset UpdatedAt);

/// <summary>
/// Demo 专用 key。生产环境建议把 source/environment 也放进 key 前缀，避免不同源共用 DB 时互相覆盖。
/// </summary>
public static class DemoKeys
{
    public const string Prefix = "roadmap:lease-fencing-demo:";

    public static RedisKey Lease => new(Prefix + "lease");

    public static RedisKey Epoch => new(Prefix + "epoch");

    public static RedisKey State => new(Prefix + "state");
}
