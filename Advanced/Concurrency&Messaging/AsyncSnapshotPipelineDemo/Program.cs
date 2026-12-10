using System.Threading.Channels;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AsyncSnapshotPipelineDemo;

/// <summary>
/// 组合根：只负责装配依赖与启动宿主，不含任何业务逻辑。
/// 管线以 Generic Host + BackgroundService 承载：
/// 接入 → 加工 → 存储三个阶段各自是宿主托管服务，停机信号（Ctrl+C / RunSeconds 到期）
/// 沿管线逐级传递，完成「排干 → flush → 汇总」的优雅收尾。
/// </summary>
public static class Program
{
    public static async Task Main(string[] args)
    {
        var builder = Host.CreateApplicationBuilder(args);
        ConfigureServices(builder);

        using var host = builder.Build();

        // 用 StartAsync + WaitForShutdownAsync 而不是 RunAsync：后者在返回前会释放宿主，
        // 导致停机后无法再解析服务做汇总输出。WaitForShutdownAsync 在优雅停机完成后返回，宿主仍然存活。
        await host.StartAsync();
        await host.WaitForShutdownAsync();

        PrintSummary(host);
    }

    private static void ConfigureServices(HostApplicationBuilder builder)
    {
        // HostOptions 从 "Pipeline" 节绑定（ShutdownTimeout 即排干兜底时限）
        builder.Services.Configure<HostOptions>(
            builder.Configuration.GetSection(PipelineOptions.SectionName));

        builder.Services.AddOptions<PipelineOptions>()
            .BindConfiguration(PipelineOptions.SectionName)
            .Validate(options => options.RunSeconds >= 0, "Pipeline:RunSeconds 不能为负数（0 = 不限时长）")
            .Validate(options => options.MetricsIntervalSeconds >= 1, "Pipeline:MetricsIntervalSeconds 至少为 1")
            .Validate(options => options.RawChannelCapacity >= 1, "Pipeline:RawChannelCapacity 至少为 1")
            .ValidateOnStart();

        builder.Services.AddOptions<SourceStageOptions>()
            .BindConfiguration(SourceStageOptions.SectionName)
            .Validate(options => options.CandidateChannelCapacity >= 1, "SourceStage:CandidateChannelCapacity 至少为 1")
            .Validate(options => options.FreshnessSeconds >= 1, "SourceStage:FreshnessSeconds 至少为 1")
            .ValidateOnStart();

        builder.Services.AddOptions<ProcessorStageOptions>()
            .BindConfiguration(ProcessorStageOptions.SectionName)
            .Validate(options => options.PartitionCount >= 1, "ProcessorStage:PartitionCount 至少为 1")
            .Validate(options => options.PartitionCapacity >= 1, "ProcessorStage:PartitionCapacity 至少为 1")
            .ValidateOnStart();

        builder.Services.AddOptions<StoreStageOptions>()
            .BindConfiguration(StoreStageOptions.SectionName)
            .Validate(options => options.PartitionCount >= 1, "StoreStage:PartitionCount 至少为 1")
            .Validate(options => options.PartitionCapacity >= 1, "StoreStage:PartitionCapacity 至少为 1")
            .Validate(options => options.MaxBatchSize >= 1, "StoreStage:MaxBatchSize 至少为 1")
            .Validate(options => options.FlushIntervalSeconds >= 1, "StoreStage:FlushIntervalSeconds 至少为 1")
            .ValidateOnStart();

        builder.Services.AddOptions<DeadLetterOptions>()
            .BindConfiguration(DeadLetterOptions.SectionName)
            .Validate(options => options.Capacity >= 1, "DeadLetter:Capacity 至少为 1")
            .ValidateOnStart();

        builder.Services.AddSingleton<PipelineMetrics>();

        // 阶段边界通道：以独立类型注册 Reader/Writer，让「谁只能写、谁只能读」在依赖注入层面就成立。
        builder.Services.AddSingleton(services =>
        {
            var pipelineOptions = services.GetRequiredService<IOptions<PipelineOptions>>().Value;
            var metrics = services.GetRequiredService<PipelineMetrics>();
            return Channel.CreateBounded<RawEvent>(
                new BoundedChannelOptions(pipelineOptions.RawChannelCapacity)
                {
                    FullMode = BoundedChannelFullMode.DropOldest,
                    SingleReader = true,
                    SingleWriter = true
                },
                _ => metrics.RecordRawDropped());
        });
        builder.Services.AddSingleton(services => services.GetRequiredService<Channel<RawEvent>>().Writer);
        builder.Services.AddSingleton(services => services.GetRequiredService<Channel<RawEvent>>().Reader);

        // 数据源列表来自 appsettings.json 的 "Sources" 数组
        builder.Services.AddSingleton<IReadOnlyList<IEventSource>>(services =>
        {
            var sourceOptions = services.GetRequiredService<IConfiguration>()
                .GetSection("Sources").Get<List<SourceOptions>>() ?? [];
            if (sourceOptions.Count == 0)
            {
                throw new InvalidOperationException("appsettings.json 的 Sources 至少配置一个来源");
            }

            foreach (var option in sourceOptions)
            {
                if (string.IsNullOrWhiteSpace(option.Name))
                {
                    throw new InvalidOperationException("Sources 元素的 Name 不能为空");
                }

                if (option.OutageEverySeconds > 0 && option.OutageSeconds >= option.OutageEverySeconds)
                {
                    throw new InvalidOperationException($"source={option.Name} 的 OutageSeconds 必须小于 OutageEverySeconds");
                }
            }

            var loggerFactory = services.GetRequiredService<ILoggerFactory>();
            return sourceOptions
                .Select(option => (IEventSource)new GeneratedEventSource(
                    option, loggerFactory.CreateLogger<GeneratedEventSource>()))
                .ToList();
        });

        // 存储与死信：同一个单例既实现业务契约（写入侧）又作为宿主服务（消费侧）
        builder.Services.AddSingleton<BatchedSnapshotStore>();
        builder.Services.AddSingleton<ISnapshotStore>(services => services.GetRequiredService<BatchedSnapshotStore>());
        builder.Services.AddSingleton<DeadLetterService>();
        builder.Services.AddSingleton<IDeadLetterSink>(services => services.GetRequiredService<DeadLetterService>());

        builder.Services.AddSingleton<TimedShutdownService>();
        builder.Services.AddSingleton<MetricsReporterService>();
        builder.Services.AddSingleton<SnapshotProcessingService>();
        builder.Services.AddSingleton<SourceIngestionService>();

        // Host 按注册顺序启动、按倒序停机。期望的停机顺序：
        // 接入（停止水源并把残余排干进 input）→ 加工（排干 input 并写下完成信号）→ 死信 → 存储（做完最后一次 flush）。
        // 因此这里按期望停机顺序的倒序注册，并用同一单例挂到 IHostedService 上。
        builder.Services.AddHostedService(services => services.GetRequiredService<TimedShutdownService>());
        builder.Services.AddHostedService(services => services.GetRequiredService<MetricsReporterService>());
        builder.Services.AddHostedService(services => services.GetRequiredService<BatchedSnapshotStore>());
        builder.Services.AddHostedService(services => services.GetRequiredService<DeadLetterService>());
        builder.Services.AddHostedService(services => services.GetRequiredService<SnapshotProcessingService>());
        builder.Services.AddHostedService(services => services.GetRequiredService<SourceIngestionService>());
    }

    /// <summary>停机后输出最终汇总（等价于生产中的「收尾报表 / 落盘校验」）。</summary>
    private static void PrintSummary(IHost host)
    {
        var logger = host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("Summary");
        var store = host.Services.GetRequiredService<ISnapshotStore>();
        var deadLetters = host.Services.GetRequiredService<IDeadLetterSink>();
        var metrics = host.Services.GetRequiredService<PipelineMetrics>();
        var snapshot = store.Snapshot();

        logger.LogInformation(
            "流水线结束：distinct snapshots={Count} deadLetters={DeadLetters} processed={Processed} dropped={Dropped}",
            snapshot.Count, deadLetters.Count, metrics.Processed, metrics.DroppedTotal);

        foreach (var item in snapshot.OrderBy(pair => pair.Key))
        {
            logger.LogInformation(
                "{Key} => value={Value} delta={Delta} state={State}",
                item.Key, item.Value.Value, item.Value.Delta, item.Value.State);
        }
    }
}
