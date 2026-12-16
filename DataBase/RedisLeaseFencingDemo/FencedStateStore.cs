using System.Text.Json;
using StackExchange.Redis;

namespace RedisLeaseFencingDemo;

/// <summary>
/// 带 fencing 校验的共享状态存储。
///
/// 单写租约只能降低并发写入概率，不能单独解决“旧 leader 在 GC/网络停顿后恢复”的问题。
/// 因此每次写状态都要把当前 lease token 一起交给 Lua：
/// - token 与 Redis 当前 lease 不一致：整次写入被拒绝；
/// - token 一致：写入状态。
///
/// 生产系统通常会在同一个脚本里批量写多个状态 key，这里保留单个 key 是为了让主线更清楚。
/// </summary>
public sealed class FencedStateStore
{
    private readonly IDatabase _db;

    public FencedStateStore(IDatabase db)
    {
        _db = db;
    }

    public async Task<bool> WriteAsync(
        string? leaseToken,
        DemoState state,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(leaseToken))
        {
            return false;
        }

        var json = JsonSerializer.Serialize(state);
        var result = await _db.ScriptEvaluateAsync(
            WriteScript,
            [DemoKeys.Lease, DemoKeys.State],
            [leaseToken, json]).ConfigureAwait(false);

        return result.ToString() == "1";
    }

    public async Task<DemoState?> ReadAsync(CancellationToken cancellationToken = default)
    {
        var value = await _db.StringGetAsync(DemoKeys.State).ConfigureAwait(false);
        if (value.IsNull)
        {
            return null;
        }

        return JsonSerializer.Deserialize<DemoState>(value.ToString());
    }

    /// <summary>
    /// KEYS[1] = lease key
    /// KEYS[2] = state key
    /// ARGV[1] = 写入者持有的 lease token
    /// ARGV[2] = 状态 JSON
    ///
    /// 检查和写入在同一个 Lua 脚本里完成，因此不会出现
    /// “检查 token 时还是 leader，真正 SET 时已经被接管”的窗口。
    /// </summary>
    private const string WriteScript = """
        if redis.call('GET', KEYS[1]) ~= ARGV[1] then
          return 0
        end
        redis.call('SET', KEYS[2], ARGV[2])
        return 1
        """;
}
