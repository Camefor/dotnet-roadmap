using System.Net.WebSockets;
using System.Threading.Channels;

namespace AsyncSnapshotPipelineDemo;

public sealed class SourceCoordinator(IReadOnlyCollection<IEventSource> sources)
{
    private readonly IReadOnlyCollection<IEventSource> _sources = sources;
    private readonly Dictionary<string, DateTimeOffset> _lastSeen = [];

    public async Task RunAsync(
        ChannelWriter<RawEvent> output,
        CancellationToken cancellationToken)
    {
        var candidates = Channel.CreateBounded<RawEvent>(new BoundedChannelOptions(256)
        {
            FullMode = BoundedChannelFullMode.DropOldest,
            SingleReader = true,
            SingleWriter = false
        });

        var producers = _sources.Select(source => Task.Run(async () =>
        {
            await foreach (var item in source.ReadAsync(cancellationToken))
            {
                await candidates.Writer.WriteAsync(item, cancellationToken);
            }
        }, cancellationToken)).ToArray();

        //source.ReadAsync(cancellationToken) 永远不结束(模拟源源不断接收数据)
        //Task.WhenAll(producers)就永远不会完成，producerCompletion 的 finally 永远不会执行;
        //TryComplete()也就永远不会触发，消费者 while (await WaitToReadAsync(...)) 永远不会自然退出。
        var producerCompletion = Task.Run(async () =>
        {
            try
            {
                await Task.WhenAll(producers);
            }
            finally
            {
                //TryComplete 的语义是：「从今往后永远不会再有数据了」。
                //对无限生产的数据源（Kafka消费、TCP 推送、WebSocket），这个条件本来就不该成立——
                //所以：管线本来就应该一直跑，while 不退出是预期行为，不是 bug；
                //-停机不应该靠「生产者自然结束」，而应该靠外部取消信号（服务优雅停机、Ctrl + C、超时）；
                //-你的 demo 里 CancellationTokenSource(TimeSpan.FromSeconds(120)) 就是干这个的：120
                //秒后取消，生产者抛出取消异常 → WhenAll 完成 → TryComplete 执行 → 消费者收尾。
                candidates.Writer.TryComplete();
            }
        });

        try
        {
            while (await candidates.Reader.WaitToReadAsync(cancellationToken))
            {
                while (candidates.Reader.TryRead(out var candidate))
                {
                    _lastSeen[candidate.Source] = candidate.OccurredAt;
                    var activeSource = _sources
                        .Where(source => _lastSeen.TryGetValue(source.Name, out var seen)
                            && candidate.OccurredAt - seen <= TimeSpan.FromSeconds(2))
                        .OrderByDescending(source => source.Priority)
                        .FirstOrDefault();

                    // 只转发当前仍然新鲜且优先级最高的来源，模拟故障切换与择优。
                    if (activeSource?.Name == candidate.Source)
                    {
                        await output.WriteAsync(candidate, cancellationToken);
                    }
                }

                if (producers.All(task => task.IsCompleted) && candidates.Reader.Count == 0)
                {
                    break;
                }
            }
        }
        finally
        {
            candidates.Writer.TryComplete();
            await Task.WhenAll(producers);
            await producerCompletion;
            output.TryComplete();
        }
    }
}
