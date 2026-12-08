# AsyncSnapshotPipelineDemo


- 多来源接入与“当前最佳来源”选择，提炼为 `SourceCoordinator`。
- 消息反序列化、分区、状态计算和模型组装，提炼为 `SnapshotProcessor`。
- 有界队列、按 Key 分区、攒批和异步写入，提炼为 `AsyncBatchStore`。
- 存储层仅用 `ConcurrentDictionary` 模拟，便于替换为真实 KV 存储而不改变处理链路。

## 文件职责

- `Program.cs`：只负责组装依赖和启动流水线。
- `Models.cs`：定义跨阶段传递的事件、快照和存储条目模型。
- `GeneratedEventSource.cs`：提供可替换的虚构消息源实现。
- `SourceCoordinator.cs`：汇聚来源并执行新鲜度/优先级择优。
- `SnapshotProcessor.cs`：按分区并行加工事件。
- `AsyncBatchStore.cs`：按 Key 分区、攒批并写入内存存储。

## 数据流

```text
GeneratedEventSource（可替换为 Kafka、MQ、HTTP、Redis 队列）
        ↓
SourceCoordinator（有界 Channel + 来源新鲜度/优先级择优）
        ↓
SnapshotProcessor（按实体分区，并行加工）
        ↓
AsyncBatchStore（按 Key 分区、批量合并、异步写入）
        ↓
ConcurrentDictionary（本地内存，模拟 Redis 适配器）
```

## 运行

```powershell
dotnet run --project .\Advanced\Concurrency&Messaging\AsyncSnapshotPipelineDemo\AsyncSnapshotPipelineDemo.csproj
```

## 可替换点

- 将 `GeneratedEventSource` 实现替换为 MQ/Kafka Consumer、HTTP Polling 或 Redis 队列读取器。
- 将 `AsyncBatchStore.FlushAsync` 替换为 Redis Pipeline、批量写入 API 或其他 KV 存储客户端。
- 生产环境应根据消息可靠性需求调整丢弃策略、重试、死信和优雅停机流程。

---

# 附录：数据链路与异步行为教程

> 本附录把本 demo 的完整数据链路、异步方法执行方式、Channel 收尾机制与分区设计整理成教程，便于对照代码复习并发与消息管道知识。

## 1. 总览：四级 Channel 流水线

```text
GeneratedEventSource ×2（mq-primary / api-fallback）
        │  await foreach → WriteAsync（每个源一个 producer 任务）
        ▼
candidates（SourceCoordinator 内部通道：256，DropOldest，多写单读）
        │  WaitToReadAsync + TryRead
        │  新鲜度（2 秒）+ 优先级 → 只转发「当前最佳来源」
        ▼
output.WriteAsync == Program.input.Writer
        │
        ▼
input（Program 创建：256，DropOldest，单读单写）
        │  ReadAllAsync
        ▼
SnapshotProcessor 分发循环
        │  partition = (EntityId.GetHashCode() & int.MaxValue) % 3
        ├──────────────┬──────────────┐
        ▼              ▼              ▼
   partitions[0]  partitions[1]  partitions[2]（各 128，DropOldest，单读）
        │              │              │
        ▼              ▼              ▼
   ConsumePartitionAsync ×3（并发任务，各自维护 previousValues）
        │  delta → state → _store.EnqueueAsync
        ▼
AsyncBatchStore
        │  entry.Key = "snapshot:{EntityId}" → hash % 3 → _partitions[i]
        ▼
   _partitions[0..2]（各 256，DropOldest，多写单读）
        │  WaitToReadAsync + TryRead → 攒批
        ▼
   FlushAsync → ConcurrentDictionary（模拟 Redis / KV 存储）
```

### 1.1 通道清单

| # | 通道 | 创建位置 | 容量与策略 | 写者 | 读者 |
|---|------|----------|------------|------|------|
| 1 | `candidates` | `SourceCoordinator.RunAsync` | 256，DropOldest | 每个 producer（多写） | Coordinator 主循环（单读） |
| 2 | `input` | `Program.Main` | 256，DropOldest | `SourceCoordinator`（单写） | `SnapshotProcessor.RunAsync`（单读） |
| 3 | `partitions[0..2]` | `SnapshotProcessor.RunAsync` | 各 128，DropOldest | 分发循环（实际单写） | 每个 `ConsumePartitionAsync`（单读） |
| 4 | `_partitions[0..2]` | `AsyncBatchStore` 构造函数 | 各 256，DropOldest | 各 processor 消费者（多写） | Store 的 `ConsumePartitionAsync`（单读） |

### 1.2 数据逐级流转

1. **source 产出**：`GeneratedEventSource.ReadAsync` 是 `IAsyncEnumerable<RawEvent>` 异步迭代器，每 25–55ms `yield` 一条事件，每个源共 18 条。
2. **producer 汇聚**：`SourceCoordinator` 为每个 `IEventSource` 启动一个 `Task.Run` 生产者任务，把该源的所有事件写入内部 `candidates` 通道。
3. **择优过滤**：`SourceCoordinator.RunAsync` 的消费者循环从 `candidates` 取事件，更新 `_lastSeen`，在「最近 2 秒内出现过」的来源中选 `Priority` 最高者，只有当前事件来自该来源时才转发。
4. **进入 input**：转发目标 `output` 就是 `Program.Main` 创建的 `input` 通道的 `Writer`。
5. **分发到分区**：`SnapshotProcessor.RunAsync` 用 `ReadAllAsync` 从 `input` 读事件，按 `(EntityId.GetHashCode() & int.MaxValue) % 3` 选择分区并写入对应分区通道。
6. **分区加工**：每个分区各有一个 `ConsumePartitionAsync` 任务，独立维护 `previousValues`，计算 `delta` 并判定 `state`，再调用 `_store.EnqueueAsync`。
7. **Store 再分区**：`AsyncBatchStore.EnqueueAsync` 用 `entry.Key`（`snapshot:{EntityId}`）哈希到自己的 3 个分区通道。
8. **攒批落库**：Store 每个分区消费者维护 `batch` 字典（同 Key 保留最后一条），满足 `batch.Count >= 8` 或距上次刷新不少于 150ms 时 `FlushAsync`，写入 `ConcurrentDictionary`。
9. **停机信号逐级传递**：见第 4 节。

## 2. 各阶段代码行为拆解

### 2.1 SourceCoordinator：多源汇聚与择优

```csharp
var producers = _sources.Select(source => Task.Run(async () =>
{
    await foreach (var item in source.ReadAsync(cancellationToken))
    {
        await candidates.Writer.WriteAsync(item, cancellationToken);
    }
}, cancellationToken)).ToArray();
```

- `Task.Run(Func<Task>)` 会拆包 async lambda：返回的任务代表「整个源被读完、写完」的过程，而不是线程池开始执行的那一刻。
- `Task.Run` 的第二个参数 `cancellationToken` 只影响任务能否被调度启动；真正让迭代停止的是 `ReadAsync` / `WriteAsync` 内部观察到的同一个 token。
- `candidates` 是**多写单读**通道：多个 producer 并发写，只有一个消费者循环读。

择优逻辑：

```csharp
_lastSeen[candidate.Source] = candidate.OccurredAt;
var activeSource = _sources
    .Where(source => _lastSeen.TryGetValue(source.Name, out var seen)
        && candidate.OccurredAt - seen <= TimeSpan.FromSeconds(2))
    .OrderByDescending(source => source.Priority)
    .FirstOrDefault();

if (activeSource?.Name == candidate.Source)
{
    await output.WriteAsync(candidate, cancellationToken);
}
```

- 每个来源记录最后出现时间；2 秒内出现过才算「新鲜」。
- 新鲜来源中优先级最高的成为 `activeSource`；只转发来自它的事件。
- 效果：`mq-primary` 持续推送时永远压过 `api-fallback`；`mq-primary` 静默超过 2 秒后，`api-fallback` 自动接管。

### 2.2 SnapshotProcessor：按实体分区并行加工

```csharp
var consumers = partitions.Select((partition, index) => ConsumePartitionAsync(
    partition.Reader, index, cancellationToken)).ToArray();

await foreach (var item in input.ReadAllAsync(cancellationToken))
{
    var partition = (item.EntityId.GetHashCode() & int.MaxValue) % _partitionCount;
    await partitions[partition].Writer.WriteAsync(item, cancellationToken);
}

foreach (var partition in partitions)
{
    partition.Writer.TryComplete();
}

await Task.WhenAll(consumers);
```

- 先创建 3 个分区通道，并**先启动** 3 个消费者任务，再开始分发——保证数据一写进分区就有人在消费。
- `Select(...).ToArray()` 中的 `ToArray()` 很关键：`Select` 是惰性的，不枚举就不会调用 `ConsumePartitionAsync`；`ToArray` 强制启动所有消费者并收集 `Task`。
- 分区计算 `(EntityId.GetHashCode() & int.MaxValue) % _partitionCount`：`& int.MaxValue` 清掉符号位，保证下标非负。
- 分发循环结束后，对每个分区 `TryComplete`，再 `Task.WhenAll(consumers)` 等待所有消费者把剩余数据消费完。
- `ConsumePartitionAsync` 的 `previousValues` 是**每个分区私有的局部状态**：同一 `EntityId` 永远落在同一分区、同一消费者里，因此无需锁。
- `delta = Value - previous`，`> 20` 为 `surge`，`< -20` 为 `drop`，其余 `steady`。注意首条事件 `previous` 为 0，`delta` 就是完整值，通常直接判为 `surge`。

### 2.3 AsyncBatchStore：按 Key 攒批写入

```csharp
public ValueTask EnqueueAsync(StorageEntry entry, CancellationToken cancellationToken)
{
    var partition = (entry.Key.GetHashCode() & int.MaxValue) % _partitions.Length;
    return _partitions[partition].Writer.WriteAsync(entry, cancellationToken);
}
```

- 每个分区一个消费者，`batch` 字典以 `entry.Key` 为键：同一批次内相同 Key 只保留最后一条，减少无效写入。
- 攒批条件：条数达到 `maxBatchSize`（默认 8）立即刷；或距上次刷新超过 150ms 且有数据时刷。
- 注意：150ms 判断只在 `WaitToReadAsync` 唤醒后执行；如果之后完全没有新消息，不足 8 条的小批次会等到下一条消息或通道完成时才刷新。
- `FlushAsync` 把每个 `StorageEntry.Value` 写入 `ConcurrentDictionary`，模拟 Redis / KV 适配器。
- `StartAsync` 返回 `Task.WhenAll(3 个分区消费者)`；`Complete()` 对 3 个分区 `TryComplete`，让消费者收尾退出。

## 3. 异步方法行为详解

### 3.1 `Task.Run` 与 async lambda

| 写法 | 行为 |
|------|------|
| `Task.Run(() => SyncMethod())` | 把同步方法丢到线程池执行 |
| `Task.Run(async () => await AsyncMethod())` | 把 async 方法交给线程池启动；返回任务在 async 方法整体完成后完成 |
| 直接调用 `AsyncMethod()` | 在**当前调用线程**上同步执行到第一个挂起的 await，然后返回 Task；不额外占用线程 |

`SourceCoordinator` 用 `Task.Run` + async lambda 启动生产者；`SnapshotProcessor` 直接调用 `ConsumePartitionAsync` 启动消费者——两者都能实现并发，区别只是是否借用线程池启动。

### 3.2 async 方法的「热任务」启动语义

调用一个 `async Task` 方法时，方法体会**同步执行到第一个未完成的 await** 才返回。例如 `ConsumePartitionAsync`：

1. 同步执行 `var previousValues = new Dictionary<string, decimal>();`；
2. 进入 `await foreach`，第一次 `MoveNextAsync` 因分区通道为空而挂起；
3. 方法返回一个 `Task` 给调用者，此时消费者已经「在等数据」了。

所以 `partitions.Select((partition, index) => ConsumePartitionAsync(...)).ToArray()` 会立即启动全部 3 个消费者。若写成 `var consumers = partitions.Select(...);` 而不枚举，则不会启动任何消费者。

### 3.3 `await foreach`、`ReadAllAsync`、`WaitToReadAsync`、`TryRead`

- `ChannelReader<T>.ReadAllAsync(token)` 返回 `IAsyncEnumerable<T>`，本质是「循环 `WaitToReadAsync`，再循环 `TryRead`」，直到通道完成且读空。
- `WaitToReadAsync` 返回 `ValueTask<bool>`：
  - `true`：有数据可读，或通道尚未完成、未来可能有数据；
  - `false`：通道已完成且缓冲区已空；
  - token 取消时抛 `OperationCanceledException`。
- `TryRead` 是**同步非阻塞**：有数据立即取走并返回 `true`，没有返回 `false`。
- 所以典型模式是「外层异步等信号，内层同步批量取干」：

```csharp
while (await reader.WaitToReadAsync(token))
{
    while (reader.TryRead(out var item))
    {
        // 同步处理当前所有积压数据
    }
}
```

`SourceCoordinator` 手写了这个双层循环；`SnapshotProcessor` 用 `await foreach (ReadAllAsync())` 是它的简写形式。

### 3.4 `await` 与线程

- `await` 不会创建新线程；它只是「挂起当前方法，把线程还给线程池」。
- await 之后的续体可能在线程池的任意线程上恢复；不要依赖线程 ID、`ThreadStatic` 等线程亲和状态。
- `SingleReader = true` 表示「同一时刻只有一个消费者在读」，是**逻辑保证**，不是线程绑定；`ConsumePartitionAsync` 的 `previousValues` 安全，是因为每个分区只有一个消费者任务，而不是因为始终在同一个线程。
- `WriteAsync` 返回 `ValueTask`；在 `DropOldest` 模式下通道满时直接丢最老的数据、写入立即成功，所以这个 await 通常是同步完成的。改成 `FullMode.Wait` 后，它才会真正挂起形成背压。

### 3.5 异常与取消

- 生产者抛异常 → 对应 `producer` 任务变为 `Faulted`；`Task.WhenAll` 会等所有任务结束后变为 Faulted，其 `Exception` 是 `AggregateException`，`await` 时抛第一个。
- 取消 → 相关任务变为 `Canceled`；`WhenAll` 在没有失败但存在取消时变为 Canceled。
- 如果取消的是 `WaitToReadAsync` / `ReadAllAsync` 使用的 token，消费循环以 `OperationCanceledException` 结束，而不是正常 `false` 结束。
- `finally` 中的清理代码可以执行，但如果 `await` 本身抛异常，后续语句会被跳过（见 4.5）。

## 4. Channel 完成信号与优雅停机

### 4.1 `TryComplete` 的精确语义

```text
                    TryComplete() 第一次调用 → 返回 true
[Open 开放] ─────────────────────────────────────────► [Completed 已完成]
  可读可写                                              不可再写
                                                        已有缓冲：仍可读
                                                        WriteAsync：抛 ChannelClosedException
                                                        TryWrite：返回 false
                                                        读空后 WaitToReadAsync：返回 false
                                                        再次 TryComplete：返回 false（不抛异常）
```

| 行为 | 说明 |
|------|------|
| 返回值 | 第一次关闭返回 `true`；已关闭时返回 `false` |
| 幂等 | 多写者 / 多线程重复调用安全，不会抛异常 |
| 已有数据 | 不会清空，读者仍可读完 |
| 后续写入 | `WriteAsync` 抛 `ChannelClosedException`；`TryWrite` 返回 `false` |
| 读者结束 | 通道完成且缓冲区为空时，`WaitToReadAsync` 返回 `false`，`ReadAllAsync` 正常结束 |
| 带错误关闭 | `TryComplete(exception)`：读者读完后收到包装了该异常的 `ChannelClosedException` |

`Complete()` 与 `TryComplete()` 的区别：`Complete()` 在通道已经完成时会抛 `ChannelClosedException`，所以多写者场景应使用 `TryComplete()`。

### 4.2 `Task.WhenAll` 的精确语义

- 等待数组内**全部任务**进入终态（成功 / 失败 / 取消）后才完成，不会因某个先失败而提前返回。
- 任一任务失败 → 返回 Faulted，`Exception` 聚合所有失败任务的异常；`await` 抛第一个。
- 无失败但有取消 → 返回 Canceled。
- 不负责启动任务；任务在创建时已经启动。
- 同一个任务可以被多次 await，每次结果一致，不会重复执行。

### 4.3 `producerCompletion` 为什么用 `finally`

```csharp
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
```

- 正常：所有 producer 读完 → `WhenAll` 完成 → `TryComplete` 关通道 → 消费者读空后退出。
- 异常 / 取消：`WhenAll` 以 Faulted / Canceled 完成 → `finally` 仍会 `TryComplete`，消费者不会永远等。
- 它是一个监督任务，本身也要被 await（否则它的异常无人观察）。

### 4.4 完整停机链路

```text
所有 producer 结束（正常 / 异常 / 取消）
        │  producerCompletion: await Task.WhenAll(producers)
        ▼
candidates.Writer.TryComplete()
        │
        ▼
while (await candidates.Reader.WaitToReadAsync(...)) 读到 false → RunAsync 退出
        │
        ▼  RunAsync finally: output.TryComplete()
SnapshotProcessor 的 input.ReadAllAsync 结束
        │
        ▼
3 个 partition.Writer.TryComplete() → await Task.WhenAll(consumers)
        │
        ▼
processorTask 完成
        │
        ▼  Program: store.Complete()
3 个 store 分区 TryComplete → await storeTask 完成 → 打印最终快照
```

### 4.5 常见错误

1. **每个生产者完成时各自 `TryComplete`**：先完成者会把其他生产者的写入路径关掉，其他生产者抛 `ChannelClosedException`。正确做法：`WhenAll` 后统一关。
2. **以为 `TryComplete` 会丢数据**：不会；缓冲仍可读。丢数据的是 `DropOldest` / `DropWrite`。
3. **`finally` 中 `await Task.WhenAll(producers)` 抛异常**：后续 `output.TryComplete()` 不执行，下游可能永远等待。生产代码应把「关闭下游」放进嵌套 `try/finally` 或移到前面。
4. **用 `IsCompleted` 判断成功**：它包含 `Faulted` 和 `Canceled`，必须结合 `IsFaulted` / `IsCanceled`。
5. **生产者无限运行时等待 `WhenAll`**：`WhenAll` 永远不会完成，`TryComplete` 永远不会触发——这是长连接 / 实时行情的正常状态，应通过取消令牌停机，而不是等生产者自然结束。

## 5. 分区机制：哈希路由与状态所有权

```text
"item-00" ──hash──► partition 1 ──► ConsumePartitionAsync(1)
"item-01" ──hash──► partition 2 ──► ConsumePartitionAsync(2)
"item-02" ──hash──► partition 0 ──► ConsumePartitionAsync(0)
"item-03" ──hash──► partition 1 ──► ConsumePartitionAsync(1)   ← 与 item-00 同分区
```

- 同一 `EntityId` → 同一分区 → 同一 `ConsumePartitionAsync`，所以 `previousValues` 不需要锁，且同一实体的事件保持顺序。
- 不同分区由不同任务并行处理，互不阻塞。
- 这与 Kafka partition、Redis Cluster slot、分库分表是同一思想：用哈希把 Key 的读写收敛到一个分区，用顺序性换掉同步开销。
- 注意事项：
  - `GetHashCode()` 可能为负，必须 `& int.MaxValue`；
  - .NET 的字符串哈希进程内稳定、跨进程随机化，跨进程 / 跨重启需要稳定哈希（xxHash、MurmurHash 等）；
  - 哈希倾斜会导致热点分区；
  - 分区数一旦确定，扩容需要重新分布数据。

## 6. 运行与实验

### 6.1 正常运行

```powershell
dotnet run --project .\Advanced\Concurrency&Messaging\AsyncSnapshotPipelineDemo\AsyncSnapshotPipelineDemo.csproj
```

预期输出：

- `processor partition=..., entity=..., state=...`：每条事件的处理日志；
- `store batch flushed size=...`：批量刷盘日志；
- `store partition=... stopped`：每个 store 分区消费者退出；
- `completed; distinct snapshots=...`：最终快照数量；
- 每个 `snapshot:item-xx => value=..., delta=..., state=...`。

### 6.2 当前工作区的实验性改动

当前工作区（未提交）把 `SourceCoordinator.cs` 的 `producerCompletion` 与 `finally` 收尾块、以及 `Program.cs` 的 `store.Complete()` 注释掉了，用于观察「缺少完成信号会怎样」。此时：

- `candidates.Writer` 永远不会 `TryComplete`；
- 主循环只能依赖 `producers.All(t => t.IsCompleted) && candidates.Reader.Count == 0` 手动 break，存在竞态，可能停在 `WaitToReadAsync` 直到取消；
- 即使 break 成功，`output.TryComplete()` 未执行 → `input.Writer` 不关闭 → `SnapshotProcessor` 的 `ReadAllAsync` 永不结束 → `await processorTask` 卡到 120 秒取消；
- `store.Complete()` 未执行 → `storeTask` 同样无法结束；
- `producers` 未被 await，生产者异常不会被观察。

要恢复本文描述的优雅停机，取消这些注释即可。

### 6.3 可以做的实验

1. 把 `GeneratedEventSource` 的 `for (index < 18)` 改成 `while (true)`：观察无限生产时 `producerCompletion` 永远不会触发，管线只能靠取消令牌停止。
2. 注释掉 `SnapshotProcessor` 中的 `partition.Writer.TryComplete()`：观察 `await Task.WhenAll(consumers)` 永远不会返回。
3. 把分区数从 3 改为 1 和 5：观察并行度与哈希分布变化。
4. 把 `FullMode` 从 `DropOldest` 改为 `Wait`：观察生产者因背压变慢、`WriteAsync` 真正异步等待。
5. 在 `ConsumePartitionAsync` 里打印 `Environment.CurrentManagedThreadId`：观察 await 前后线程可能变化。

## 7. FAQ

**Q1：为什么 `SourceCoordinator` 需要 `candidates` 和 `input` 两个通道，不能直接写到 `input`？**

`candidates` 负责把多个 producer 汇聚给一个消费者做择优过滤；`input` 是阶段边界，让 `SourceCoordinator` 与下游 `SnapshotProcessor` 解耦。合并也可以工作，但职责边界会变模糊，独立通道也便于替换任意一段。

**Q2：为什么 `SingleReader = true`？**

每个通道都设计为只有一个消费者任务。`SingleReader = true` 向 Channel 实现承诺这一点，便于内部优化，同时从设计上保证 `previousValues`、`_lastSeen` 这类状态不会被并发访问。

**Q3：`DropOldest` 会丢数据吗？**

会。通道满时丢弃最老的消息，这是行情类场景常见的「保最新值」策略。需要可靠数据时应改为 `FullMode.Wait`（背压）或使用持久化队列 / 死信机制。

**Q4：`await source.RunAsync(input.Writer, ...)` 会阻塞后面的代码吗？**

会等到 `RunAsync` 返回，但 `processorTask` 和 `storeTask` 在它之前就已经启动，因此三个阶段是并发运行的。`RunAsync` 返回只代表 source 阶段结束（在当前工作区版本中还要注意完成信号被注释的问题）。

**Q5：为什么 `Task.WhenAll(producers)` 可以 await 多次？**

任务在创建时已经启动，多次 await 只是多次观察同一个任务的结果，不会重新执行。第二次 await 一个已完成的任务几乎是零成本的。

**Q6：`ConsumePartitionAsync` 为什么不用 `Task.Run`？**

async 方法调用后会在当前线程上执行到第一个挂起的 await，然后返回 Task；等待期间不占用线程，已经具备异步并发能力。`Task.Run` 只适用于需要把同步阻塞工作移到线程池的场景。
