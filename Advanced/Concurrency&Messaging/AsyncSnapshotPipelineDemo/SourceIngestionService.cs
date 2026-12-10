using System.Threading.Channels;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AsyncSnapshotPipelineDemo;

/// <summary>
/// 接入阶段：把多个 IEventSource 汇聚到 candidates 通道，按「新鲜度 + 优先级」择优，
/// 只把当前最佳来源的事件转发到下游 input 通道（模拟故障切换与择优）。
/// 停机语义：外部取消 → 生产者停下 → 排干 candidates 残余 → 完成 input 通道（告诉下游「不会再有数据」）。
/// </summary>
public sealed class SourceIngestionService(
    IReadOnlyList<IEventSource> sources,
    ChannelWriter<RawEvent> output,
    IOptions<SourceStageOptions> options,
    PipelineMetrics metrics,
    ILogger<SourceIngestionService> logger) : BackgroundService
{
    private readonly SourceStageOptions _options = options.Value;
    private readonly Dictionary<string, DateTimeOffset> _lastSeen = [];

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var candidates = Channel.CreateBounded<RawEvent>(
            new BoundedChannelOptions(_options.CandidateChannelCapacity)
            {
                FullMode = BoundedChannelFullMode.DropOldest,
                SingleReader = true,
                SingleWriter = false
            },
            _ => metrics.RecordCandidatesDropped());

        var producers = sources.Select(source => Task.Run(async () =>
        {
            await foreach (var item in source.ReadAsync(stoppingToken))
            {
                await candidates.Writer.WriteAsync(item, stoppingToken);
            }
        }, stoppingToken)).ToArray();

        // source.ReadAsync(cancellationToken) 永远不结束(模拟源源不断接收数据)
        // Task.WhenAll(producers)就永远不会完成，producerCompletion 的 finally 永远不会执行;
        // TryComplete()也就永远不会触发，消费者 while (await WaitToReadAsync(...)) 永远不会自然退出。
        // TryComplete 的语义是：「从今往后永远不会再有数据了」。
        // 对无限生产的数据源（Kafka消费、TCP 推送、WebSocket），这个条件本来就不该成立——
        // 所以：管线本来就应该一直跑，while 不退出是预期行为，不是 bug；
        // 停机不应该靠「生产者自然结束」，而应该靠外部取消信号（服务优雅停机、Ctrl+C、定时停机）。
        // 本 demo 里 RunSeconds 到期触发的 StopApplication（等价 Ctrl+C / SIGTERM）就是干这个的。
        var producerCompletion = Task.Run(async () =>
        {
            try
            {
                await Task.WhenAll(producers);
            }
            finally
            {
                candidates.Writer.TryComplete();
            }
        });

        logger.LogInformation(
            "接入阶段启动：sources={Sources}",
            string.Join(", ", sources.Select(source => $"{source.Name}(priority={source.Priority})")));

        try
        {
            await ForwardLoopAsync(candidates.Reader, stoppingToken);
        }
        catch (OperationCanceledException)
        {
            // 取消是预期的停机信号，不是错误
        }
        finally
        {
            // 停机收尾的顺序很关键：
            // 1) 先等生产者停下（它们观察同一个令牌，会快速退出），避免「先关通道、生产者后写」的竞态；
            // 2) 再关闭 candidates 并排干残余事件；
            // 3) 最后完成下游 input 通道——这一步必须无条件执行。
            //
            // 修复过的坑：曾经的写法是 finally 里先 await Task.WhenAll(producers) 再 output.TryComplete()，
            // 当生产者因取消抛异常时，后面的完成信号被跳过，下游 ReadAllAsync 永远等不到 true→false，
            // 整条管线在停机时挂死。原则：把「必须执行的完成信号」放进最内层 finally，保证任何路径都执行。
            await SwallowAsync(Task.WhenAll(producers));
            candidates.Writer.TryComplete();
            await SwallowAsync(producerCompletion);
            await DrainCandidatesAsync(candidates.Reader);
            output.TryComplete();
        }

        logger.LogInformation("接入阶段结束（input 通道已完成）");
    }

    /// <summary>
    /// 主转发循环：外层异步等信号，内层同步批量取干。
    /// 上游生产者自然结束（有限数据源）时，producerCompletion 会完成 candidates，
    /// WaitToReadAsync 返回 false，循环自然退出，无需额外的手动 break 判断。
    /// </summary>
    private async Task ForwardLoopAsync(ChannelReader<RawEvent> reader, CancellationToken cancellationToken)
    {
        while (await reader.WaitToReadAsync(cancellationToken))
        {
            while (reader.TryRead(out var candidate))
            {
                await SelectAndForwardAsync(candidate, cancellationToken);
            }
        }
    }

    /// <summary>停机排干：生产者已停，通道已关闭，把缓冲里剩余的候选事件按同样的择优规则转发完。</summary>
    private async Task DrainCandidatesAsync(ChannelReader<RawEvent> reader)
    {
        while (reader.TryRead(out var candidate))
        {
            await SelectAndForwardAsync(candidate, CancellationToken.None);
        }
    }

    private async ValueTask SelectAndForwardAsync(RawEvent candidate, CancellationToken cancellationToken)
    {
        _lastSeen[candidate.Source] = candidate.OccurredAt;
        var activeSource = sources
            .Where(source => _lastSeen.TryGetValue(source.Name, out var seen)
                && candidate.OccurredAt - seen <= TimeSpan.FromSeconds(_options.FreshnessSeconds))
            .OrderByDescending(source => source.Priority)
            .FirstOrDefault();

        // 只转发当前仍然新鲜且优先级最高的来源，模拟故障切换与择优。
        if (activeSource?.Name == candidate.Source)
        {
            await output.WriteAsync(candidate, cancellationToken);
        }
    }

    /// <summary>吞掉取消（预期停机路径），记录其他生产者异常，但不阻断停机收尾。</summary>
    private async Task SwallowAsync(Task task)
    {
        try
        {
            await task;
        }
        catch (OperationCanceledException)
        {
            // 预期停机路径
        }
        catch (Exception exception)
        {
            logger.LogError(exception, "接入阶段生产者异常（不影响停机收尾）");
        }
    }
}
