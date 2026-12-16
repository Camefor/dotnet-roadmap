using System.Text;
using RedisLeaseFencingDemo;
using StackExchange.Redis;

Console.OutputEncoding = Encoding.UTF8;

try
{
    var options = DemoOptions.Parse(args);
    Console.WriteLine("=== Redis Lease + Fencing Demo ===");
    Console.WriteLine($"Redis: {MaskRedisConnection(options.RedisConnection)}");
    Console.WriteLine($"Workers: {options.WorkerCount}, lease TTL: {options.LeaseTtl.TotalSeconds:0.0}s, renew: {options.RenewInterval.TotalSeconds:0.0}s");
    Console.WriteLine($"Key prefix: {DemoKeys.Prefix}");
    Console.WriteLine();

    var configuration = ConfigurationOptions.Parse(options.RedisConnection);
    configuration.AbortOnConnectFail = false;

    using var connection = await ConnectionMultiplexer.ConnectAsync(configuration);
    var db = connection.GetDatabase();
    var ping = await db.PingAsync();
    Console.WriteLine($"Redis PING 成功，RTT={ping.TotalMilliseconds:0.0}ms");

    if (options.ResetDemoKeys)
    {
        // 只删除本 Demo 固定前缀的三个 key。
        // 请务必使用专用的本地/测试 Redis，不要指向生产实例。
        await db.KeyDeleteAsync([DemoKeys.Lease, DemoKeys.Epoch, DemoKeys.State]);
        Console.WriteLine("已清理 Demo key。");
    }

    var workers = Enumerable.Range(1, options.WorkerCount)
        .Select(index => new WorkerNode(
            db,
            $"worker-{index}",
            options.LeaseTtl,
            options.WorkInterval,
            options.RenewInterval))
        .ToArray();

    using var runCts = new CancellationTokenSource(options.RunDuration);
    var workerTasks = workers
        .Select(worker => worker.RunAsync(runCts.Token))
        .ToArray();

    var reader = new SnapshotReader(new FencedStateStore(db), options.QueryCacheTtl);
    using var readerCts = CancellationTokenSource.CreateLinkedTokenSource(runCts.Token);
    var readerTask = ReadLoopAsync(reader, readerCts.Token);

    var leader = await WaitForLeaderAsync(workers, TimeSpan.FromSeconds(5), runCts.Token);
    if (leader == null)
    {
        Console.WriteLine("没有观察到 leader，跳过故障演示。");
    }
    else
    {
        // 先运行几秒，让 leader 正常写入几次，再模拟长时间停顿。
        await Task.Delay(TimeSpan.FromSeconds(2), runCts.Token);
        Console.WriteLine();
        Console.WriteLine($"=== 故障演示：暂停 {leader.InstanceId}，超过 lease TTL ===");

        await leader.PauseAndAttemptStaleWriteAsync(
            options.LeaseTtl + TimeSpan.FromSeconds(1),
            runCts.Token);
        Console.WriteLine("=== 故障演示结束，继续观察剩余运行时间 ===");
        Console.WriteLine();
    }

    try
    {
        await Task.WhenAll(workerTasks);
    }
    catch (OperationCanceledException) when (runCts.IsCancellationRequested)
    {
        // RunDuration 到期，属于正常结束。
    }

    readerCts.Cancel();
    try
    {
        await readerTask;
    }
    catch (OperationCanceledException)
    {
        // 正常结束。
    }

    var finalState = await new FencedStateStore(db).ReadAsync();
    Console.WriteLine();
    Console.WriteLine("=== 最终 Redis 状态 ===");
    Console.WriteLine(finalState == null
        ? "<null>"
        : $"seq={finalState.Sequence}, writer={finalState.WriterId}, epoch={finalState.Epoch}, updated={finalState.UpdatedAt:O}");
    Console.WriteLine("Demo 结束。");
}
catch (Exception ex)
{
    Console.Error.WriteLine("Demo 运行失败：");
    Console.Error.WriteLine(ex);
    if (ex is ArgumentException or FormatException)
    {
        Console.Error.WriteLine();
        Console.Error.WriteLine("请检查命令行参数；示例：dotnet run --project DataBase/RedisLeaseFencingDemo -- --reset");
    }
    else
    {
        Console.Error.WriteLine();
        Console.Error.WriteLine("请确认 Redis 已启动，例如：docker run --rm -p 6379:6379 redis:7");
    }

    Environment.ExitCode = 1;
}

static async Task<WorkerNode?> WaitForLeaderAsync(
    IReadOnlyCollection<WorkerNode> workers,
    TimeSpan timeout,
    CancellationToken cancellationToken)
{
    var deadline = DateTimeOffset.UtcNow + timeout;
    while (DateTimeOffset.UtcNow < deadline)
    {
        var leader = workers.FirstOrDefault(worker => worker.IsLeader);
        if (leader != null)
        {
            return leader;
        }

        await Task.Delay(100, cancellationToken);
    }

    return null;
}

static string MaskRedisConnection(string value)
{
    const string passwordMarker = "password=";
    var passwordIndex = value.IndexOf(passwordMarker, StringComparison.OrdinalIgnoreCase);
    if (passwordIndex < 0)
    {
        return value;
    }

    var passwordEnd = value.IndexOf(',', passwordIndex + passwordMarker.Length);
    if (passwordEnd < 0)
    {
        passwordEnd = value.Length;
    }

    return value[..(passwordIndex + passwordMarker.Length)] + "***" + value[passwordEnd..];
}

static async Task ReadLoopAsync(SnapshotReader reader, CancellationToken cancellationToken)
{
    while (!cancellationToken.IsCancellationRequested)
    {
        var state = await reader.GetAsync(cancellationToken);
        Console.WriteLine(state == null
            ? "[reader] <null>"
            : $"[reader] seq={state.Sequence}, writer={state.WriterId}, epoch={state.Epoch}");

        await Task.Delay(1000, cancellationToken);
    }
}
