namespace AsyncSnapshotPipelineDemo;

public sealed class GeneratedEventSource(string name, int priority, int seed) : IEventSource
{
    public string Name { get; } = name;

    public int Priority { get; } = priority;

    /// <summary>
    /// 模拟从数据源获取数据，抽象成生产者源源不断地产生RawEvent数据。
    /// </summary>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async IAsyncEnumerable<RawEvent> ReadAsync(
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var random = new Random(seed);
        for (var index = 0; index < int.MaxValue; index++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            // 模拟获取数据源的延迟
            await Task.Delay(TimeSpan.FromMilliseconds(5 + random.Next(30)), cancellationToken);

            yield return new RawEvent(
                Name,
                 $"item-{Guid.NewGuid():D}",
                //$"item-{index % 5:00}", 
                DateTimeOffset.UtcNow,
                100 + random.Next(0, 80),
                new Dictionary<string, string> { ["format"] = "demo" });
        }
    }
}
