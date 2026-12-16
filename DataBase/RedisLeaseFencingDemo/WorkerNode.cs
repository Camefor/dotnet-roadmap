using StackExchange.Redis;

namespace RedisLeaseFencingDemo;

/// <summary>
/// 模拟一个应用实例（生产环境通常对应一个 Pod）。
///
/// 每个实例都持续做本地工作，但只有持有 Redis 租约的实例才会把状态写到共享存储。
/// 这样既保留了“所有实例都在跑”的热备能力，又避免了多个实例同时写同一份状态。
/// </summary>
public sealed class WorkerNode
{
    private readonly RedisLeaseManager _lease;
    private readonly FencedStateStore _store;
    private readonly TimeSpan _workInterval;
    private readonly TimeSpan _flushInterval;
    private readonly SemaphoreSlim _pauseGate = new(1, 1);

    private long _sequence;

    public WorkerNode(
        IDatabase db,
        string instanceId,
        TimeSpan leaseTtl,
        TimeSpan workInterval,
        TimeSpan flushInterval)
    {
        InstanceId = instanceId;
        _lease = new RedisLeaseManager(db, instanceId, leaseTtl);
        _store = new FencedStateStore(db);
        _workInterval = workInterval;
        _flushInterval = flushInterval;
    }

    public string InstanceId { get; }

    public bool IsLeader => _lease.IsLeader;

    public long Sequence => Interlocked.Read(ref _sequence);

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        var nextFlushAt = DateTimeOffset.UtcNow + _flushInterval;

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                // PauseAndAttemptStaleWriteAsync 会占用这个 gate，用来模拟一次长时间 GC/VM 停顿。
                await _pauseGate.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    await Task.Delay(_workInterval, cancellationToken).ConfigureAwait(false);
                    Interlocked.Increment(ref _sequence);

                    if (DateTimeOffset.UtcNow >= nextFlushAt)
                    {
                        nextFlushAt = DateTimeOffset.UtcNow + _flushInterval;
                        await FlushOnceAsync(cancellationToken).ConfigureAwait(false);
                    }
                }
                finally
                {
                    _pauseGate.Release();
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // 正常停机。
        }
        finally
        {
            await _lease.ReleaseAsync(CancellationToken.None).ConfigureAwait(false);
            _pauseGate.Dispose();
        }
    }

    private async Task FlushOnceAsync(CancellationToken cancellationToken)
    {
        // 先拿/续租。注意：租约续期失败时，TryAcquireOrRenewAsync 会清掉本地 token。
        var isLeader = await _lease.TryAcquireOrRenewAsync(cancellationToken).ConfigureAwait(false);
        if (!isLeader)
        {
            Log("非 leader，仅计算本地状态，不写 Redis。");
            return;
        }

        var state = CreateState();
        var accepted = await _store.WriteAsync(_lease.CurrentToken, state, cancellationToken).ConfigureAwait(false);

        if (accepted)
        {
            Log($"写入成功 seq={state.Sequence}, epoch={state.Epoch}");
        }
        else
        {
            Log("写入被 fencing 拒绝。说明本实例已经不是当前 leader。");
        }
    }

    /// <summary>
    /// 专门用于教学的故障场景：
    /// 1. 暂停当前 leader 的处理循环，模拟长时间 GC/VM pause；
    /// 2. 等待时间超过 lease TTL；
    /// 3. 其他实例会接管 lease；
    /// 4. 暂停结束时，仍然用旧 token 尝试写一次；
    /// 5. Lua 发现 token 不匹配，拒绝这次过期写入。
    /// </summary>
    public async Task PauseAndAttemptStaleWriteAsync(TimeSpan pause, CancellationToken cancellationToken)
    {
        await _pauseGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            Log($"暂停 {pause.TotalSeconds:0.0}s，模拟 GC/VM pause。");
            await Task.Delay(pause, cancellationToken).ConfigureAwait(false);

            // 此处刻意不调用 TryAcquireOrRenewAsync。
            // 我们要模拟“旧 leader 恢复后，拿着旧 token 继续写”的危险动作。
            var state = CreateState();
            var accepted = await _store.WriteAsync(_lease.CurrentToken, state, cancellationToken).ConfigureAwait(false);

            if (accepted)
            {
                Log("旧 leader 写入成功，这说明 fencing 保护失效，属于异常情况。");
            }
            else
            {
                Log("旧 leader 写入被 fencing 拒绝，符合预期。");
            }
        }
        finally
        {
            _pauseGate.Release();
        }
    }

    private DemoState CreateState()
    {
        return new DemoState(
            Sequence,
            InstanceId,
            _lease.Epoch,
            DateTimeOffset.UtcNow);
    }

    private void Log(string message)
    {
        Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] [{InstanceId}] {message}");
    }
}
