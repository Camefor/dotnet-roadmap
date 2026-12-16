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
        var redis = ReadDefaultRedisConnection();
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

    /// <summary>
    /// 连接优先级：
    /// 1. 命令行 --redis；
    /// 2. 环境变量 REDIS_CONNECTION；
    /// 3. 本地 appsettings.local.json（该文件被 .gitignore 忽略）；
    /// 4. localhost:6379。
    ///
    /// 这样密码不会进入 Git，Demo 又可以在本机直接运行。
    /// </summary>
    private static string ReadDefaultRedisConnection()
    {
        var environmentConnection = Environment.GetEnvironmentVariable("REDIS_CONNECTION");
        if (!string.IsNullOrWhiteSpace(environmentConnection))
        {
            return NormalizeRedisConnection(environmentConnection);
        }

        var localConfig = Path.Combine(AppContext.BaseDirectory, "appsettings.local.json");
        if (File.Exists(localConfig))
        {
            using var document = System.Text.Json.JsonDocument.Parse(File.ReadAllText(localConfig));
            var root = document.RootElement;

            if (root.TryGetProperty("Redis", out var redis)
                && redis.TryGetProperty("ConnectionString", out var direct))
            {
                return NormalizeRedisConnection(direct.GetString() ?? "localhost:6379");
            }

            if (root.TryGetProperty("ConnectionStrings", out var connectionStrings)
                && connectionStrings.TryGetProperty("Redis", out var named))
            {
                return NormalizeRedisConnection(named.GetString() ?? "localhost:6379");
            }
        }

        return "localhost:6379";
    }

    /// <summary>
    /// 兼容两种写法：
    /// - StackExchange.Redis 原生：host:port,password=xxx
    /// - URI 风格：redis://host:port,password
    /// </summary>
    private static string NormalizeRedisConnection(string value)
    {
        var text = value.Trim();
        if (!text.StartsWith("redis://", StringComparison.OrdinalIgnoreCase))
        {
            return text;
        }

        var rest = text["redis://".Length..];
        var commaIndex = rest.IndexOf(',');
        if (commaIndex > 0)
        {
            var endpoint = rest[..commaIndex];
            var password = rest[(commaIndex + 1)..];
            return password.Contains("password=", StringComparison.OrdinalIgnoreCase)
                ? rest
                : $"{endpoint},password={password},abortConnect=false";
        }

        if (Uri.TryCreate(text, UriKind.Absolute, out var uri))
        {
            var password = uri.UserInfo;
            if (password.Contains(':'))
            {
                password = password[(password.IndexOf(':') + 1)..];
            }

            var database = uri.AbsolutePath.Trim('/');
            var databasePart = string.IsNullOrWhiteSpace(database) ? string.Empty : $",defaultDatabase={database}";
            var passwordPart = string.IsNullOrWhiteSpace(password) ? string.Empty : $",password={password}";
            return $"{uri.Host}:{uri.Port}{passwordPart}{databasePart},abortConnect=false";
        }

        return rest;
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
