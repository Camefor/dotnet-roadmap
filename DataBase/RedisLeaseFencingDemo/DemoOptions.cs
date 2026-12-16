namespace RedisLeaseFencingDemo;

/// <summary>
/// Demo 的可调参数。
/// 所有时间参数都刻意保持简短，方便在一分钟内观察“租约过期、接管、旧写者被 fencing 拒绝”的完整过程。
/// </summary>
public sealed record DemoOptions(
    string RedisConnection,
    int WorkerCount,
    TimeSpan RunDuration,
    TimeSpan LeaseTtl,
    TimeSpan RenewInterval,
    TimeSpan WorkInterval,
    TimeSpan QueryCacheTtl,
    bool ResetDemoKeys)
{
    public static DemoOptions Parse(string[] args)
    {
        var redis = "localhost:6379";
        var workers = 3;
        var runSeconds = 18;
        var leaseSeconds = 3;
        var renewSeconds = 1;
        var cacheMilliseconds = 500;
        var reset = false;

        for (var i = 0; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--redis":
                    redis = ReadValue(args, ref i, "--redis");
                    break;
                case "--workers":
                    workers = int.Parse(ReadValue(args, ref i, "--workers"));
                    break;
                case "--run-seconds":
                    runSeconds = int.Parse(ReadValue(args, ref i, "--run-seconds"));
                    break;
                case "--lease-seconds":
                    leaseSeconds = int.Parse(ReadValue(args, ref i, "--lease-seconds"));
                    break;
                case "--renew-seconds":
                    renewSeconds = int.Parse(ReadValue(args, ref i, "--renew-seconds"));
                    break;
                case "--cache-ms":
                    cacheMilliseconds = int.Parse(ReadValue(args, ref i, "--cache-ms"));
                    break;
                case "--reset":
                    reset = true;
                    break;
                default:
                    throw new ArgumentException($"未知参数: {args[i]}");
            }
        }

        if (workers <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(workers), "worker 数量必须大于 0。");
        }

        if (leaseSeconds <= renewSeconds)
        {
            throw new ArgumentException("lease-seconds 必须大于 renew-seconds，否则租约会在下一次续租前过期。");
        }

        if (runSeconds <= leaseSeconds)
        {
            throw new ArgumentException("run-seconds 必须大于 lease-seconds，否则来不及演示接管。");
        }

        return new DemoOptions(
            redis,
            workers,
            TimeSpan.FromSeconds(runSeconds),
            TimeSpan.FromSeconds(leaseSeconds),
            TimeSpan.FromSeconds(renewSeconds),
            TimeSpan.FromMilliseconds(200),
            TimeSpan.FromMilliseconds(cacheMilliseconds),
            reset);
    }

    private static string ReadValue(string[] args, ref int index, string name)
    {
        if (index + 1 >= args.Length)
        {
            throw new ArgumentException($"参数 {name} 缺少值。");
        }

        index++;
        return args[index];
    }
}
