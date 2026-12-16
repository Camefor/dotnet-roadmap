using StackExchange.Redis;

namespace RedisLeaseFencingDemo;

/// <summary>
/// Redis 租约管理器。
///
/// 关键概念：
/// 1. lease key 表示“当前谁有资格写共享状态”；
/// 2. TTL 让进程崩溃后租约可以自动释放；
/// 3. renew 只允许当前 token 的持有者续期；
/// 4. epoch 是 fencing token 的一部分，每次成功接管都会递增。
///
/// token = "{instanceId}|{epoch}"。
/// 共享状态的写入脚本会检查这个 token；旧 leader 即使从长时间停顿中恢复，
/// 也不能用旧 token 覆盖新 leader 的数据。
/// </summary>
public sealed class RedisLeaseManager
{
    private readonly IDatabase _db;
    private readonly TimeSpan _leaseTtl;
    private readonly SemaphoreSlim _gate = new(1, 1);

    private string? _token;

    public RedisLeaseManager(IDatabase db, string instanceId, TimeSpan leaseTtl)
    {
        _db = db;
        InstanceId = instanceId;
        _leaseTtl = leaseTtl;
    }

    public string InstanceId { get; }

    public bool IsLeader { get; private set; }

    /// <summary>本次调用是否刚刚获得租约，便于上层决定是否先做一次状态合并。</summary>
    public bool JustAcquired { get; private set; }

    public string? CurrentToken => _token;

    public long Epoch { get; private set; }

    /// <summary>
    /// 获取或续租。只有返回 true 的实例才允许写共享状态。
    /// </summary>
    public async Task<bool> TryAcquireOrRenewAsync(CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            JustAcquired = false;

            if (_token != null)
            {
                var renewed = await EvalAsync(
                    RenewScript,
                    [DemoKeys.Lease],
                    [_token, ToRedisValue(_leaseTtl)]).ConfigureAwait(false);

                if (ToLong(renewed) == 1)
                {
                    IsLeader = true;
                    return true;
                }

                // 续租失败说明 token 已不是当前 owner，立即放弃本地 leader 身份。
                _token = null;
                IsLeader = false;
            }

            var acquired = await EvalAsync(
                AcquireScript,
                [DemoKeys.Lease, DemoKeys.Epoch],
                [InstanceId, ToRedisValue(_leaseTtl)]).ConfigureAwait(false);
            var epoch = ToLong(acquired);
            if (epoch <= 0)
            {
                IsLeader = false;
                return false;
            }

            Epoch = epoch;
            _token = $"{InstanceId}|{epoch}";
            IsLeader = true;
            JustAcquired = true;
            return true;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// 主动释放租约。释放也必须校验 token，避免误删其他实例刚接管的租约。
    /// </summary>
    public async Task ReleaseAsync(CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_token == null)
            {
                return;
            }

            await EvalAsync(
                ReleaseScript,
                [DemoKeys.Lease],
                [_token]).ConfigureAwait(false);

            _token = null;
            IsLeader = false;
        }
        finally
        {
            _gate.Release();
        }
    }

    private Task<RedisResult> EvalAsync(string script, RedisKey[] keys, RedisValue[] values)
    {
        return _db.ScriptEvaluateAsync(script, keys, values);
    }

    private static RedisValue ToRedisValue(TimeSpan value)
    {
        return (long)value.TotalMilliseconds;
    }

    private static long ToLong(RedisResult result)
    {
        return long.TryParse(result.ToString(), out var value) ? value : 0;
    }

    /// <summary>
    /// 获取租约和 epoch 必须是一个原子操作。
    /// 如果先 GET 再 SET，两个实例可能同时认为自己拿到了锁。
    /// Lua 在 Redis 单线程内执行，所以 EXISTS + INCR + SET 不会被其他客户端插入。
    /// </summary>
    private const string AcquireScript = """
        if redis.call('EXISTS', KEYS[1]) == 1 then
          return 0
        end
        local epoch = redis.call('INCR', KEYS[2])
        redis.call('SET', KEYS[1], ARGV[1] .. '|' .. epoch, 'PX', ARGV[2])
        return epoch
        """;

    private const string RenewScript = """
        if redis.call('GET', KEYS[1]) ~= ARGV[1] then
          return 0
        end
        redis.call('PEXPIRE', KEYS[1], ARGV[2])
        return 1
        """;

    private const string ReleaseScript = """
        if redis.call('GET', KEYS[1]) ~= ARGV[1] then
          return 0
        end
        return redis.call('DEL', KEYS[1])
        """;
}
