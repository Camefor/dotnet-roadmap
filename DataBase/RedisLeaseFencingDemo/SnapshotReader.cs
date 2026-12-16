namespace RedisLeaseFencingDemo;

/// <summary>
/// 查询侧的最小读缓存。
///
/// 生产系统中，查询通常远多于写入；如果每个查询都读 Redis，会把读压力直接放大到 Redis。
/// 这里用进程内 TTL 缓存演示：
/// - 每个 Pod 自己缓存，不共享；
/// - 缓存命中时不访问 Redis；
/// - 缓存过期后最多回源一次（本 Demo 没有做 single-flight，多个并发请求仍可能同时回源）。
/// </summary>
public sealed class SnapshotReader
{
    private readonly FencedStateStore _store;
    private readonly TimeSpan _cacheTtl;
    private readonly Lock _gate = new();

    private DemoState? _cached;
    private DateTimeOffset _expiresAt;
    private bool _hasCachedValue;

    public SnapshotReader(FencedStateStore store, TimeSpan cacheTtl)
    {
        _store = store;
        _cacheTtl = cacheTtl;
    }

    public async Task<DemoState?> GetAsync(CancellationToken cancellationToken = default)
    {
        var now = DateTimeOffset.UtcNow;
        lock (_gate)
        {
            if (_hasCachedValue && _expiresAt > now)
            {
                return _cached;
            }
        }

        var state = await _store.ReadAsync(cancellationToken).ConfigureAwait(false);
        lock (_gate)
        {
            _cached = state;
            _hasCachedValue = true;
            _expiresAt = DateTimeOffset.UtcNow.Add(_cacheTtl);
        }

        return state;
    }
}
