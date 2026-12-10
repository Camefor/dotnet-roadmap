# AsyncSnapshotPipelineDemo

教学 demo：一条进程内「行情快照」异步管线，按企业级工程化方式组织——
Generic Host 托管、配置驱动、分区并行、攒批落库、死信通道、运行指标、优雅停机。

- 多来源接入与「当前最佳来源」选择，提炼为 `SourceIngestionService`。
- 消息分区、状态计算和模型组装，提炼为 `SnapshotProcessingService`。
- 有界队列、按 Key 分区、攒批和异步写入，提炼为 `BatchedSnapshotStore`（实现 `ISnapshotStore`）。
- 单条失败不杀管线，进入不可丢的死信通道，提炼为 `DeadLetterService`（实现 `IDeadLetterSink`）。
- 队列深度 / 丢弃计数 / 刷新延迟周期汇报，提炼为 `MetricsReporterService`。
- 定时停机信号（模拟 Ctrl+C / SIGTERM），提炼为 `TimedShutdownService`。
- 存储层仅用 `ConcurrentDictionary` 模拟，便于替换为真实 KV 存储而不改变处理链路。

## 组件与职责

| 文件 | 职责 |
| --- | --- |
| `Program.cs` | 组合根：Host 装配、配置校验、停机顺序注册、汇总输出 |
| `PipelineOptions.cs` | 全部配置项的强类型定义（Options 模式） |
| `Models.cs` | `RawEvent` / `ProcessedSnapshot` / `StorageEntry` / `DeadLetterRecord` / `IEventSource` |
| `GeneratedEventSource.cs` | 可替换的虚构消息源：种子可复现，可模拟故障静默与畸形报文 |
| `SourceIngestionService.cs` | 汇聚多来源、新鲜度 + 优先级择优、停机排干 |
| `SnapshotProcessingService.cs` | 按 EntityId 分区并行加工、单条容错、完成信号下发 |
| `SnapshotStore.cs` | `ISnapshotStore` 契约 + 攒批实现（模拟 KV 适配器） |
| `DeadLetterService.cs` | `IDeadLetterSink` 契约 + 死信消费与告警日志 |
| `PipelineMetrics.cs` | 线程安全计数器（丢弃、处理量、flush 延迟等） |
| `MetricsReporterService.cs` | 周期性输出指标 |
| `TimedShutdownService.cs` | RunSeconds 到期触发 StopApplication |
| `appsettings.json` | 全部容量 / 批量 / 窗口 / 来源配置 |

## 数据流

```text
GeneratedEventSource ×2（mq-primary / api-fallback，来自配置）
        │  await foreach → WriteAsync（每个源一个 producer 任务）
        ▼
candidates（256，DropOldest，多写单读，丢弃计数）
        │  WaitToReadAsync + TryRead；新鲜度（2s）+ 优先级 → 只转发「当前最佳来源」
        ▼
input（256，DropOldest，单读单写，丢弃计数）
        │  ReadAllAsync（不观察停机令牌：排干语义）
        ▼
SnapshotProcessingService 分发循环
        │  partition = (EntityId.GetHashCode() & int.MaxValue) % 3
        ├──────────────┬──────────────┐
        ▼              ▼              ▼
   partitions[0..2]（各 128，DropOldest，单读，丢弃计数）
        │  ConsumePartitionAsync ×3（并发任务，各自维护 previousValues）
        │  delta → state → 写入存储；单条异常 → 死信（不可丢）
        ▼
BatchedSnapshotStore（按 entry.Key 哈希再分区）
        │  _partitions[0..2]（各 256，DropOldest，多写单读，丢弃计数）
        │  WaitToReadAsync + TryRead → 攒批（同批同 Key 保留最后值）
        ▼
   FlushAsync（计时 → 指标）→ ConcurrentDictionary（模拟 Redis / KV）

死信旁路：加工阶段 catch → 死信通道（256，Wait 背压，不可丢）→ 日志 + 计数
```

## 可靠性语义：可丢与不可丢

| 路径 | 通道 | 满载策略 | 语义 | 观测方式 |
| --- | --- | --- | --- | --- |
| 行情事件 | candidates / input / 加工分区 / 存储分区 | DropOldest | 可丢：保最新值，旧值本来就快过期 | 全部有丢弃计数（指标行 `dropped(...)`） |
| 失败事件 | 死信通道 | Wait（背压） | 不可丢：失败事件丢了无法复核 | 死信计数 + 逐条告警日志 |

取舍原则：行情类系统优先保「最新」，过时数据可弃，但丢弃必须可观测；错误类数据不可丢，宁可背压拖慢上游。

## 运行

```powershell
dotnet run --project .\Advanced\Concurrency&Messaging\AsyncSnapshotPipelineDemo\AsyncSnapshotPipelineDemo.csproj
```

- 默认 `RunSeconds=30`：30 秒后自动触发停机信号（等价 Ctrl+C / SIGTERM），走完整优雅停机并打印汇总。
- `RunSeconds=0` 时不限时长，由 Ctrl+C 停机（走同一条优雅停机链路）。
- 免改配置文件快速试验（环境变量覆盖，格式「节名__键名」）：

```powershell
$env:Pipeline__RunSeconds=10; dotnet run
```

预期输出（按时间顺序）：

- `接入阶段启动 / 存储阶段启动`：各阶段就绪；
- `source=mq-primary 进入/结束模拟故障静默`，静默期间出现 `source=api-fallback` 的处理日志：备用源接管；
- `pipeline 指标：...`：每 5 秒一行，含队列深度、处理量、死信数、丢弃明细、flush 批量与延迟；
- `死信入队：...`：畸形报文（默认 2%）被隔离的告警；
- `触发停机信号` → `接入阶段结束 → 加工阶段结束 → 死信阶段结束 → 存储分区停止` → `流水线结束：distinct snapshots=5 deadLetters=... ` 与每个快照的最终值。

## 配置（appsettings.json）

| 节 | 键 | 含义 | 默认 |
| --- | --- | --- | --- |
| Pipeline | RunSeconds | 演示时长（秒，0 = 不限） | 30 |
| Pipeline | MetricsIntervalSeconds | 指标汇报间隔（秒） | 5 |
| Pipeline | RawChannelCapacity | input 通道容量 | 256 |
| Pipeline | ShutdownTimeout | 排干兜底时限（绑定到 HostOptions） | 00:00:15 |
| Sources[] | Name / Priority / Seed | 来源名 / 优先级 / 随机种子 | mq-primary(100) / api-fallback(50) |
| Sources[] | PoisonRatePercent | 畸形报文比例（%） | 2 |
| Sources[] | OutageEverySeconds / OutageSeconds | 故障静默周期 / 时长（0 = 关） | 主源 15 / 5 |
| SourceStage | CandidateChannelCapacity | candidates 通道容量 | 256 |
| SourceStage | FreshnessSeconds | 来源新鲜度窗口（秒） | 2 |
| ProcessorStage | PartitionCount / PartitionCapacity | 加工分区数 / 分区容量 | 3 / 128 |
| StoreStage | PartitionCount / PartitionCapacity | 存储分区数 / 分区容量 | 3 / 256 |
| StoreStage | MaxBatchSize / FlushIntervalSeconds | 批大小（按入批条数）/ 兜底刷新间隔（秒） | 20 / 10 |
| DeadLetter | Capacity | 死信通道容量 | 256 |

所有配置启动时强校验（`ValidateOnStart`），非法值直接拒绝启动并给出中文错误信息。

## 可替换点

- 将 `GeneratedEventSource` 替换为 MQ/Kafka Consumer、HTTP Polling 或 Redis 队列读取器（实现 `IEventSource` 即可）。
- 将 `BatchedSnapshotStore.FlushAsync` 的落库步骤替换为 Redis Pipeline / 批量写入 API（契约 `ISnapshotStore` 不变）。
- 将 `DeadLetterService` 的日志消费替换为死信 Topic / 死信表，供人工复核与重放。
- 生产环境还需要：重启恢复、幂等写入、跨实例稳定哈希（`string.GetHashCode()` 跨进程随机化）等进一步治理。

---

# 附录：数据链路与异步行为教程

> 本附录把本 demo 的完整数据链路、停机链路、异步行为与分区设计整理成教程，便于对照代码复习并发与消息管道知识。

## 1. 停机链路与优雅停机（本 demo 的重点教学项）

### 1.1 谁在什么时候停：Host 的停机顺序

Host 按**注册顺序启动、按倒序停机**。`Program.cs` 中的注册顺序（倒序即期望的停机顺序）：

```text
定时信号 → 指标 → 存储 → 死信 → 加工 → 接入
```

停机信号（Ctrl+C 或 `TimedShutdownService` 调用 `StopApplication()`）发出后，宿主逐个等待服务退出：

```text
接入阶段：停止 producers → 排干 candidates 残余 → 完成 input 通道
    ▼
加工阶段：读完 input 残余 → 关闭分区通道 → 等消费者排干 → Complete(存储 / 死信)
    ▼
死信阶段：读完残余死信 → 计数并落日志
    ▼
存储阶段：读完分区残余 → 最后一次 flush → 退出
    ▼
Program：打印最终汇总（distinct snapshots / deadLetters / dropped）
```

### 1.2 完成信号必达原则（修过的坑）

```csharp
finally
{
    // 曾经的写法（有缺陷）：
    // await Task.WhenAll(producers);
    // output.TryComplete();          ← 上一行抛异常时，这行永远不执行

    // 修复后的写法：
    await SwallowAsync(Task.WhenAll(producers));
    ...
    output.TryComplete();              // 无论正常 / 异常 / 取消，都必须执行
}
```

- 历史 bug：`finally` 里先 `await Task.WhenAll(producers)`，取消时它抛 `OperationCanceledException`，
  其后的 `output.TryComplete()` 被跳过 → 下游 `ReadAllAsync` 永远等不到完成信号 →
  整条管线只能靠进程异常退出，汇总输出永远不可达。
- 原则：**「关闭下游」这种必须执行的完成信号，要放进最内层 finally**，任何路径都要执行。
- 另一个顺序细节：先 `await` 生产者停下，**再** `TryComplete` 通道。反过来的话，
  还在收尾的生产者可能撞上已关闭的通道抛 `ChannelClosedException`，把正常停机变成错误日志。

### 1.3 为什么下游阶段不观察停机令牌

- 接入阶段观测停机令牌：它负责「停止水源」，令牌取消即停。
- 加工 / 存储 / 死信阶段**不把令牌传进读取循环**：停机语义是「把已有数据排干」而不是「立刻放弃数据」。
  它们的结束信号只有一个——上游通道完成。
- 佐证：`while (await reader.WaitToReadAsync())` 若传入已取消的令牌，缓冲区里的行情会在停机瞬间被丢弃，
  快照数据出现缺口。行情系统宁愿慢 1 秒排干，也不要在停机时丢最后一批数据。
- 兜底：若上游异常挂死导致下游永远等不到完成信号，Host 的 `ShutdownTimeout`（默认配置 15 秒）会超时告警。

### 1.4 RunAsync 与 WaitForShutdownAsync 的区别（另一个坑）

`await host.RunAsync()` 在返回前会**释放整个宿主**，之后再从 `host.Services` 解析单例做汇总会抛
`ObjectDisposedException`。需要「停机后还要读服务状态」时用：

```csharp
await host.StartAsync();
await host.WaitForShutdownAsync();   // 优雅停机完成后返回，宿主仍然存活
PrintSummary(host);
```

### 1.5 常见错误

1. **每个生产者完成时各自 `TryComplete`**：先完成者会把其他生产者的写入路径关掉。正确做法：统一在一个监督任务里关。
2. **以为 `TryComplete` 会丢数据**：不会；缓冲仍可读。丢数据的是 `DropOldest` / `DropWrite`。
3. **`finally` 中先 await 后关闭**：await 抛异常则关闭被跳过，下游永远等待（见 1.2）。
4. **把停机令牌传给下游读取循环**：停机即丢数（见 1.3）。
5. **生产者无限运行时等待 `WhenAll`**：`WhenAll` 永远不会完成——这是长连接 / 实时行情的正常状态，
   应通过停机信号 + 排干链路收尾，而不是等生产者自然结束。

## 2. 各阶段代码行为拆解

### 2.1 接入阶段：多源汇聚、择优与排干

```csharp
var producers = sources.Select(source => Task.Run(async () =>
{
    await foreach (var item in source.ReadAsync(stoppingToken))
    {
        await candidates.Writer.WriteAsync(item, stoppingToken);
    }
}, stoppingToken)).ToArray();
```

- `Task.Run(Func<Task>)` 会拆包 async lambda：返回的任务代表「整个源被读完、写完」的过程。
- `Task.Run` 的第二个参数只影响任务能否被调度启动；真正让迭代停止的是 `ReadAsync` / `WriteAsync` 内部观察到的同一个令牌。
- `candidates` 是**多写单读**通道：多个 producer 并发写，只有一个消费者循环读。

择优逻辑：

```csharp
_lastSeen[candidate.Source] = candidate.OccurredAt;
var activeSource = sources
    .Where(source => _lastSeen.TryGetValue(source.Name, out var seen)
        && candidate.OccurredAt - seen <= TimeSpan.FromSeconds(_options.FreshnessSeconds))
    .OrderByDescending(source => source.Priority)
    .FirstOrDefault();

if (activeSource?.Name == candidate.Source)
{
    await output.WriteAsync(candidate, cancellationToken);
}
```

- 每个来源记录最后出现时间；`FreshnessSeconds` 秒内出现过才算「新鲜」。
- 新鲜来源中优先级最高的成为 `activeSource`；只转发来自它的事件。
- 效果：`mq-primary` 持续推送时永远压过 `api-fallback`；主源静默超过新鲜度窗口后，备用源自动接管。
  `GeneratedEventSource` 的 `OutageEverySeconds / OutageSeconds` 就是为观察这条路径准备的。

### 2.2 加工阶段：按实体分区并行加工

```csharp
var consumers = partitions.Select((partition, index) => ConsumePartitionAsync(
    partition.Reader, index)).ToArray();

await foreach (var item in input.ReadAllAsync())
{
    var partition = (item.EntityId.GetHashCode() & int.MaxValue) % partitions.Length;
    await partitions[partition].Writer.WriteAsync(item);
}
```

- 先创建分区通道，并**先启动**全部消费者任务，再开始分发——保证数据一写进分区就有人在消费。
- `Select(...).ToArray()` 中的 `ToArray()` 很关键：`Select` 是惰性的，不枚举就不会调用 `ConsumePartitionAsync`。
- 分区计算 `& int.MaxValue` 清掉符号位，保证下标非负。
- `previousValues` 是**每个分区私有的局部状态**：同一 `EntityId` 永远落在同一分区、同一消费者里，因此无需锁。
- `delta = Value - previous`，`> 20` 为 `surge`，`< -20` 为 `drop`，其余 `steady`。
  注意首条事件 `previous` 为 0，`delta` 就是完整值，通常直接判为 `surge`。
- 单条事件加工失败（本 demo 用畸形报文模拟）不会杀死管线：`catch` 后写入死信通道，继续处理后续事件。

### 2.3 存储阶段：按 Key 攒批写入

```csharp
public ValueTask WriteAsync(StorageEntry entry, CancellationToken cancellationToken)
{
    var partition = (entry.Key.GetHashCode() & int.MaxValue) % _partitions.Length;
    return _partitions[partition].Writer.WriteAsync(entry, cancellationToken);
}
```

- 每个分区一个消费者，`batch` 字典以 `entry.Key` 为键：同一批次内相同 Key 只保留最后一条，减少无效写入。
- 攒批条件：**入批条数**达到 `MaxBatchSize`（默认 20）立即刷；或距上次刷新超过 `FlushIntervalSeconds`（默认 10 秒）且有数据时刷。
- 修过的坑：阈值一度按「去重后的 Key 数」计——实体键只有 5 个时，`batch.Count` 永远到不了 20，
  「20 条一批」静默退化成「仅超时刷新」。正确做法是按**入批条数**计数，去重只决定落库内容。
- `FlushAsync` 用 `Stopwatch` 计时并记录到指标（观察存储端压力；替换为真实 KV 后依然有效）。
- 注意：超时判断只在 `WaitToReadAsync` 唤醒后执行；若之后完全没有新消息，不足一批的残余会等到下一条消息或通道完成时才刷新。

### 2.4 死信与指标

- 死信通道与行情通道策略相反：`FullMode.Wait`（背压），容量满时拖慢加工而不是丢弃——这是「不可丢」的代价，也是它的意义。
- `PipelineMetrics` 全部用 `Interlocked` 计数：丢弃（四个环节分别计数）、处理量、死信数、flush 批次数 / 条数 / 平均与最近耗时。
- `MetricsReporterService` 每 5 秒输出一行，队列深度是背压与丢弃的先行指标。

## 3. 异步行为详解

### 3.1 `Task.Run` 与 async lambda

| 写法 | 行为 |
| --- | --- |
| `Task.Run(() => SyncMethod())` | 把同步方法丢到线程池执行 |
| `Task.Run(async () => await AsyncMethod())` | 把 async 方法交给线程池启动；返回任务在 async 方法整体完成后完成 |
| 直接调用 `AsyncMethod()` | 在**当前调用线程**上同步执行到第一个挂起的 await，然后返回 Task；不额外占用线程 |

### 3.2 async 方法的「热任务」启动语义

调用一个 `async Task` 方法时，方法体会**同步执行到第一个未完成的 await** 才返回。
所以 `partitions.Select(...ConsumePartitionAsync(...)).ToArray()` 会立即启动全部消费者；
若写成 `var consumers = partitions.Select(...);` 而不枚举，则一个都不会启动。

### 3.3 `ReadAllAsync`、`WaitToReadAsync`、`TryRead`

- `ReadAllAsync(token)` 是「循环 `WaitToReadAsync`，再循环 `TryRead`」的简写。
- `WaitToReadAsync` 返回 `ValueTask<bool>`：`true` = 有数据或未来可能有数据；`false` = 通道已完成且缓冲区已空。
- `TryRead` 是**同步非阻塞**：有数据立即取走并返回 `true`，没有返回 `false`。
- 典型模式是「外层异步等信号，内层同步批量取干」；接入阶段手写了这个双层循环。

### 3.4 await 与线程

- `await` 不会创建新线程；await 之后的续体可能在线程池的任意线程上恢复，不要依赖线程亲和状态。
- `SingleReader = true` 是**逻辑保证**（同一时刻只有一个消费者在读），不是线程绑定。
  `previousValues` 安全，是因为每个分区只有一个消费者任务，而不是因为始终在同一个线程。

## 4. 分区机制：哈希路由与状态所有权

```text
"item-00" ──hash──► partition 1 ──► ConsumePartitionAsync(1)
"item-01" ──hash──► partition 2 ──► ConsumePartitionAsync(2)
"item-02" ──hash──► partition 0 ──► ConsumePartitionAsync(0)
"item-03" ──hash──► partition 1 ──► ConsumePartitionAsync(1)   ← 与 item-00 同分区
```

- 同一 `EntityId` → 同一分区 → 同一消费者：`previousValues` 不需要锁，同一实体的事件保持顺序。
- 不同分区由不同任务并行处理，互不阻塞。
- 这与 Kafka partition、Redis Cluster slot、分库分表是同一思想：用哈希把 Key 的读写收敛到一个分区，用顺序性换掉同步开销。
- 注意事项：
  - `GetHashCode()` 可能为负，必须 `& int.MaxValue`；
  - .NET 字符串哈希进程内稳定、跨进程随机化，跨进程 / 重启需要稳定哈希（xxHash、MurmurHash 等）；
  - 哈希倾斜会导致热点分区；
  - 分区数一旦确定，扩容需要重新分布数据。

## 5. 实验

1. `Pipeline.RunSeconds=0` + Ctrl+C：观察与定时停机完全相同的优雅停机链路。
2. 主源 `OutageEverySeconds=8 / OutageSeconds=4`：故障切换更频繁，观察 `api-fallback` 接管日志。
3. `ProcessorStage.PartitionCount` 改 1 和 5：观察并行度与哈希分布变化。
4. `StoreStage.MaxBatchSize=5`：观察 flush 频率与 `avgMs` 指标变化。
5. `Sources[0].PoisonRatePercent=10`：死信显著变多，观察告警日志与死信计数。
6. `DeadLetter.Capacity=1` 且 `PoisonRatePercent=30`：观察「不可丢」路径的背压如何拖慢加工（指标里 storeQueue / rawQueue 上涨）。
7. 把 `ProcessorStage.PartitionCapacity` 改小（如 4）：缓冲区打满后观察丢弃计数从 0 变成正值——丢弃从此不再静默。

## 6. FAQ

**Q1：为什么接入阶段需要 `candidates` 和 `input` 两个通道，不能直接写到 `input`？**

`candidates` 负责把多个 producer 汇聚给一个消费者做择优过滤；`input` 是阶段边界，让接入与加工解耦。
合并也可以工作，但职责边界会变模糊，独立通道也便于替换任意一段。

**Q2：为什么到处是 `SingleReader = true`？**

每个通道都设计为只有一个消费者任务。`SingleReader = true` 向 Channel 实现承诺这一点，便于内部优化，
同时从设计上保证 `previousValues`、`_lastSeen` 这类状态不会被并发访问。

**Q3：`DropOldest` 会丢数据吗？**

会。通道满时丢弃最老的消息，这是行情类场景常见的「保最新值」策略。但**丢弃必须可观测**：
本 demo 给所有可丢通道挂了丢弃计数（指标行 `dropped(...)`）；需要可靠数据时应改为 `FullMode.Wait`（背压）或走死信/持久化队列。

**Q4：Ctrl+C 和 `RunSeconds` 到期是同一条停机链路吗？**

是。两者最终都调用 `IHostApplicationLifetime.StopApplication()`，之后按 §1.1 的顺序逐级排干、flush、汇总。

**Q5：为什么 `Task.WhenAll(producers)` 可以 await 多次？**

任务在创建时已经启动，多次 await 只是多次观察同一个任务的结果，不会重新执行。

**Q6：为什么加工阶段的消费者不用 `Task.Run`？**

async 方法调用后会在当前线程上执行到第一个挂起的 await，然后返回 Task；等待期间不占用线程，已经具备异步并发能力。
`Task.Run` 只适用于需要把同步阻塞工作移到线程池的场景。

**Q7：为什么停机后读 `host.Services` 会报 `ObjectDisposedException`？**

因为 `host.RunAsync()` 返回前会释放宿主。用 `StartAsync + WaitForShutdownAsync` 可以在停机后继续读服务状态（见 §1.4）。
