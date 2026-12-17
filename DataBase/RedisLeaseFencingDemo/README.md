# Redis 单写租约与 Fencing Token Demo

这是一个独立的分布式系统教学 Demo，演示：

- 多个 worker 竞争同一个 Redis 租约；
- leader 定期续租；
- 只有 leader 能写共享状态；
- leader 因 GC/网络停顿超过 TTL 后，新 leader 接管；
- 旧 leader 恢复后，使用旧 token 的写入被 fencing 拒绝；
- 查询侧使用进程内短缓存降低 Redis 读压力。

## 运行

先准备一个 **专用本地/测试 Redis**：

```bash
docker run --rm -p 6379:6379 redis:7
```

在仓库根目录执行：

```bash
dotnet run --project DataBase/RedisLeaseFencingDemo -- --reset
```

常用参数：

```bash
dotnet run --project DataBase/RedisLeaseFencingDemo -- --redis localhost:6379 --workers 3 --run-seconds 18 --lease-seconds 3 --renew-seconds 1 --cache-ms 500 --reset
```

`--reset` 只会删除固定前缀下的三个 Demo key：

```text
roadmap:lease-fencing-demo:lease
roadmap:lease-fencing-demo:epoch
roadmap:lease-fencing-demo:state
```

不要把它指向生产 Redis。

连接串优先级：

1. 命令行 `--redis`；
2. 环境变量 `REDIS_CONNECTION`；
3. 本地的 `appsettings.local.json`（已被 `.gitignore` 忽略，不会提交密码）；
4. 默认 `localhost:6379`。

仓库中只保留 `appsettings.example.json`，请把真实密码放在本地 `appsettings.local.json`，不要提交到 Git。

## 代码结构

- `RedisLeaseManager.cs`
  - 获取/续租/释放租约。
  - `ACQUIRE` 使用 Lua 把 `EXISTS + INCR epoch + SET lease PX` 做成原子操作。
  - `RENEW` 只有 token 仍然匹配时才延长 TTL。
- `FencedStateStore.cs`
  - 写共享状态前，用 Lua 校验当前 lease token。
  - token 不匹配时，整个写入被拒绝。
- `WorkerNode.cs`
  - 每个 worker 都有自己的本地工作循环。
  - 所有人继续计算，但只有 leader 刷共享状态。
  - `PauseAndAttemptStaleWriteAsync` 用于模拟旧 leader 从长时间停顿中恢复。
- `SnapshotReader.cs`
  - 查询侧进程内 TTL 缓存。
  - 演示“查询多、写入少”时如何降低 Redis 读压力。

## Lua 脚本详解

本 Demo 的核心逻辑都在四段 Lua 里：

1. `AcquireScript`：获取租约，生成递增 epoch；
2. `RenewScript`：校验持有者身份后续租；
3. `ReleaseScript`：校验持有者身份后释放；
4. `FencedStateStore.WriteScript`：持锁写入共享状态，token 不匹配则拒绝。

### 为什么必须用 Lua

Redis 通过 Lua 脚本把多条命令组合成一个原子操作：脚本执行期间不会穿插其他客户端的命令，其他客户端只能在脚本执行前或执行后执行命令。

如果不用 Lua，在 C# 里依次执行：

```csharp
if (!await redis.KeyExistsAsync(lockKey))
{
    var epoch = await redis.StringIncrementAsync(epochKey);
    await redis.StringSetAsync(lockKey, $"{owner}|{epoch}", expiry);
}
```

两个实例可能同时通过 `EXISTS` 检查，然后各自生成 epoch 并覆盖对方的锁，双方都认为自己拿到了锁。

**注意：原子执行不等于事务回滚。** Lua 脚本运行期间如果发生运行时错误，之前已经成功执行的命令不会自动回滚。

### AcquireScript：获取租约

```lua
if redis.call('EXISTS', KEYS[1]) == 1 then
  return 0
end
local epoch = redis.call('INCR', KEYS[2])
redis.call('SET', KEYS[1], ARGV[1] .. '|' .. epoch, 'PX', ARGV[2])
return epoch
```

参数含义：

| 参数 | 含义 | 示例 |
|------|------|------|
| `KEYS[1]` | 租约 key | `roadmap:lease-fencing-demo:lease` |
| `KEYS[2]` | epoch 计数器 key | `roadmap:lease-fencing-demo:epoch` |
| `ARGV[1]` | 当前实例 ID | `worker-1` |
| `ARGV[2]` | 租约过期时间（毫秒） | `3000` |

执行步骤：

1. `EXISTS` 判断租约是否已存在，存在则返回 `0`（获取失败）；
2. `INCR` 原子递增 epoch 计数器，得到本次持有的序号；
3. `SET` 写入 `"{实例ID}|{epoch}"`，并设置 `PX` 毫秒级过期时间；
4. 返回 epoch；返回 `0` 表示获取失败。

示例结果：

```text
KEYS[1] = worker-1|101
KEYS[2] = 101
返回值   = 101
```

`EXISTS` 和 `SET` 虽然在脚本里是两条命令，但处于同一个 Lua 脚本中，中间不会被其他客户端插入，因此不会出现两个实例同时成功获取租约的问题。

epoch 的作用不只是标识持有者，还提供了单调递增的版本号（`101 → 102 → 103`），这是 Fencing Token 的基础。

> 单机 Redis 下 `ARGV[1]` 传 epoch key 也能工作；如果将来使用 Redis Cluster，脚本涉及的所有 key 都应该通过 `KEYS` 传入，并落在同一个 Hash Slot（例如使用 `{KlineApi}` 这样的 hash tag）。当前实现已经使用 `KEYS[2]`。

### RenewScript：租约续期

```lua
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
  return 0
end
redis.call('PEXPIRE', KEYS[1], ARGV[2])
return 1
```

| 参数 | 含义 | 示例 |
|------|------|------|
| `KEYS[1]` | 租约 key | `roadmap:lease-fencing-demo:lease` |
| `ARGV[1]` | 当前持有的完整 token | `worker-1|101` |
| `ARGV[2]` | 新的过期时间（毫秒） | `3000` |

解决的问题：业务还没执行完但租约快过期。如果不续期，TTL 到期后其他实例就会接管，导致两个实例同时执行任务。

要点：

- 续期前必须校验 `GET` 出来的完整 value 是否等于自己的 token。**不能直接 `PEXPIRE`**，否则旧实例可能延长其他实例持有的租约。
- `PEXPIRE` 是**重新设置** TTL，不是在原剩余时间上累加。例如剩余 5 秒、续期为 30 秒，结果就是 30 秒。
- 返回 `1` 表示续期成功，返回 `0` 表示租约已失效或已被其他实例持有。
- 在 `RedisLeaseManager.TryAcquireOrRenewAsync` 中，续期返回 0 会立即清空本地 `_token` 并把 `IsLeader` 置为 false，后续不会再以 leader 身份写状态。
- 后台任务应周期性续期（例如 TTL 30 秒、每 10 秒续一次），不要等到快过期才续。

### ReleaseScript：释放租约

```lua
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
  return 0
end
return redis.call('DEL', KEYS[1])
```

| 参数 | 含义 | 示例 |
|------|------|------|
| `KEYS[1]` | 租约 key | `roadmap:lease-fencing-demo:lease` |
| `ARGV[1]` | 当前持有的完整 token | `worker-1|101` |

解决的问题：**不能让已经失去租约的实例删除其他实例持有的租约。**

例如 A 获取租约后因网络问题暂停，租约过期，B 接管（epoch=102）；A 恢复后尝试释放，此时 Redis 里是 `worker-2|102`，与 A 提交的 `worker-1|101` 不匹配，返回 0，B 的租约不受影响。

如果先 `GET` 再 `DEL` 两条命令分开执行，中间存在竞争窗口，所以同样必须放在 Lua 里。

### FencedStateStore.WriteScript：持锁写入

当前 Demo 写共享状态用的是单 key 版本的脚本：

```lua
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
  return 0
end
redis.call('SET', KEYS[2], ARGV[2])
return 1
```

| 参数 | 含义 | 示例 |
|------|------|------|
| `KEYS[1]` | 租约 key | `roadmap:lease-fencing-demo:lease` |
| `KEYS[2]` | 共享状态 key | `roadmap:lease-fencing-demo:state` |
| `ARGV[1]` | 写入者持有的 token | `worker-1|101` |
| `ARGV[2]` | 状态 JSON | `{"Sequence":12,...}` |

它的作用不是获取锁，而是：**只有当前租约持有者才能写共享状态。**

校验和写入在同一个 Lua 脚本里完成，不会出现“检查 token 时还是 leader，真正 SET 时已经被接管”的窗口。旧 leader 停顿恢复后拿着 `worker-1|101` 写入，而 Redis 当前租约是 `worker-2|102`，脚本直接返回 0，整次写入被拒绝。

#### 扩展到批量写入（BatchSetScript）

生产系统通常需要在同一个脚本里批量写多个状态 key。Demo 为了主线清晰只保留单 key；扩展成批量写入的脚本如下：

```lua
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
  return 0
end
for i = 2, #ARGV, 2 do
  redis.call('SET', ARGV[i], ARGV[i + 1])
end
return 1
```

参数约定：`KEYS[1]` 是租约 key，`ARGV[1]` 是完整 token，从 `ARGV[2]` 开始按 Key、Value 交替排列：

```text
ARGV[1] = worker-1|101
ARGV[2] = quote:600000
ARGV[3] = 10.25
ARGV[4] = quote:000001
ARGV[5] = 12.36
ARGV[6] = quote:300750
ARGV[7] = 325.60
```

Lua 知识点：

- `#ARGV` 取数组长度，类似 C# 的 `ARGV.Length`；
- `for i = 2, #ARGV, 2` 从第 2 个参数开始、步长为 2，等价于 `for (int i = 2; i <= args.Length; i += 2)`（Lua 下标从 1 开始）；
- 每次循环执行 `SET ARGV[i] ARGV[i + 1]`。

同样，校验与写入之间没有其他客户端抢锁的窗口。但要注意：

- 需要校验参数个数是否符合 Key/Value 配对（`#ARGV - 1` 应为偶数）；
- 如果循环中某条 `SET` 运行时出错，前面已经写入的 key 不会自动回滚；
- Redis Cluster 下这些数据 key 也应通过 `KEYS` 传入并满足同槽要求。

### 四个脚本组合起来的完整生命周期

1. A 请求 `AcquireScript`，生成 epoch=101，获得租约；
2. B 请求 `AcquireScript`，租约已存在，返回 0；
3. A 执行耗时任务，定期 `RenewScript` 续期；
4. A 调用 `WriteScript` 写状态，token 校验通过；
5. A 任务结束调用 `ReleaseScript` 释放，其他实例可以竞争。

如果 A 在执行过程中宕机或长时间停顿：

1. A 无法继续续期；
2. 租约 TTL 到期，Redis 自动删除租约；
3. B 重新获取租约，获得新的 epoch（例如 102）；
4. A 恢复后，用旧 token 续期、释放或写状态都会被拒绝。

### 设计边界与注意点

1. **epoch 只是 Fencing Token 的基础，不等于完整实现。**
   - 真正的 Fencing Token 要求下游资源也校验递增序号：A 持有 101、B 持有 102 后，如果 A 恢复后继续写数据库或文件，数据库应拒绝旧令牌 101。
   - 本 Demo 在 Redis 状态写入脚本里做了校验；但 Redis 之外的外部资源（数据库、文件、下游服务）不会自动受保护，需要资源侧配合校验 token。
2. **单个 Redis 的可靠性边界。** 如果 Redis 是主从复制，故障切换时异步复制可能丢失刚获得的租约，epoch 计数器也可能回退，因此它还不能算严格可靠的全局递增 Fencing Token。对正确性要求极高的场景需要评估 Redis 持久化与故障切换风险，或考虑 ZooKeeper、etcd。
3. **Lua 原子执行不是事务回滚。** 脚本中途运行时错误不会撤销已执行的命令，需要提前校验参数。
4. **Cluster 同槽要求。** 多 key 脚本的所有 key 必须位于同一个 Hash Slot，使用 hash tag（如 `lock:{KlineApi}` 与 `lock:{KlineApi}:epoch`）保证。

### 和 .NET 知识点的对应

| 脚本中的概念 | .NET 对应知识 |
|------|------|
| Lua 脚本 | Redis Scripting / `ScriptEvaluateAsync` |
| 原子操作 | `Interlocked`、`lock` |
| 分布式锁 | `lock`、`SemaphoreSlim` 只能协调单进程内线程，跨进程需要分布式锁 |
| TTL / 租约 | `CancellationToken`、租约生命周期 |
| Epoch | 版本号、乐观并发控制 |
| Fencing Token | 防止过期持有者写入 |
| 批量写入 | Pipeline、事务、Lua |

`lock (_lock)` 和 `SemaphoreSlim` 只在同一个进程内有效；部署多个 KlineApi 实例时，每个进程各有各的锁，彼此不知道对方的锁状态，这正是需要分布式锁的原因。

## 核心时序

正常写入：

```text
worker A
  -> 获取 lease（epoch=1）
  -> 写 state，Lua 校验 token=A|1
  -> 定期续租
```

故障接管：

```text
worker A 暂停，超过 lease TTL
  -> worker B 获取 lease（epoch=2）
  -> worker B 写 state，token=B|2
  -> worker A 恢复，仍拿 A|1 尝试写
  -> Lua 发现当前 lease 是 B|2
  -> 拒绝 A 的过期写入
```

这就是 fencing token 要解决的问题：

> “租约过期”只能让其他实例有机会接管，不能自动阻止旧实例在恢复后继续写。  
> 状态写入必须携带 token，并由 Redis 原子校验。

## 观察重点

运行输出中重点看：

- `写入成功 seq=... epoch=...`：当前 leader 正常刷状态。
- `非 leader，仅计算本地状态，不写 Redis`：其他 worker 是热备。
- `旧 leader 写入被 fencing 拒绝`：预期结果。
- `[reader] seq=... writer=...`：查询侧看到的状态来自当前有效 leader。

如果旧 leader 的过期写入成功，说明 fencing 校验失效，这是需要排查的严重问题。

## 与 LearnDLMUseRedLock.net 的区别

仓库里 `LibraryAndFramework/LearnDLMUseRedLock.net` 也演示了 Redis 分布式锁，但它和本 Demo 的定位不同：

- **LearnDLMUseRedLock.net**：基于 `RedLock.net` 库（`RedLockNet.SERedis`）的互斥锁用法示例，用锁保护一段“读-改-写”临界区。
- **本 Demo（RedisLeaseFencingDemo）**：手写 Lua 的单写租约 + Fencing Token 教学 Demo，关注租约生命周期、leader 接管以及旧 leader 写入被拒绝。

两者解决的都是“分布式环境下同一时刻只有一个实例能操作资源”，但侧重点不同。

### 核心对比

| 对比维度 | LearnDLMUseRedLock.net（RedLock.net） | 本 Demo（RedisLeaseFencingDemo） |
|------|------|------|
| 核心目标 | 用 RedLock 算法获取分布式互斥锁，保护临界区 | 单写租约（leader 选举）+ fencing token，防止过期 leader 写入 |
| 实现方式 | 第三方库 `RedLockNet.SERedis`，`IDistributedLockFactory.CreateLockAsync` | 自写 Lua 脚本，`StackExchange.Redis` 的 `ScriptEvaluateAsync` |
| Redis 拓扑 | `RedLockProvider` 只配置了单个端点 `127.0.0.1:6379`；注释说明可加多个端点。RedLock 算法需要多个**相互独立**的 Master（官方建议至少 3/5 个）做多数派，单端点时退化为单节点锁 | 单 Redis 节点（教学 Demo 定位），不涉及多节点多数派 |
| 锁标识 | 库生成的随机 value，仅用于归属校验 | `instanceId|epoch`，持有者 ID + 单调递增序号 |
| 过期与续期 | 固定 expiry（appsettings 中 5 秒）；RedLock.net 不会自动续期，业务耗时超过 expiry 锁会悄悄失效 | 显式 `RenewScript`，每次刷状态前续租；续租失败立即放弃本地 leader 身份 |
| 等锁策略 | `CreateLockAsync` 支持 wait（3 秒）+ retry（200 毫秒），并发请求排队等锁 | 非 leader 不等待，只做本地计算（热备），下一个周期再抢租约 |
| 释放 | `await using` 自动释放，库内部校验归属后删除 | `ReleaseScript` 校验完整 token 后 `DEL`；停机时在 `finally` 中释放 |
| 写入保护 | 业务写入放在锁的回调里，直接 `GET` 再 `SET`（两条命令）；锁只保证同一时刻一个执行者，锁失效后无保护 | 每次写状态都携带 token，由 Lua 原子校验当前租约；旧 leader 恢复后写入被拒绝 |
| Fencing Token | 无。随机 value 没有顺序，下游无法据此拒绝旧持有者 | 有 epoch 并在 Redis 状态写入处校验；对数据库等外部资源仍需资源侧配合校验 |
| 典型场景 | 防止重复执行、保护“读-改-写”临界区（如计数器累加） | 单写者状态刷新、行情聚合、定时任务选主，且旧 leader 可能停顿后恢复 |
| 示例形态 | ASP.NET Core `ContributionController` 的 `/With_DLM` 与 `/Without_DLM`，对比 50 并发累加结果 | 控制台多 worker 自动演示租约接管与 stale write 被拒，带查询侧缓存 |

### 关系与容易混淆的点

- **RedLock 是一种算法，不是 Redis 命令。** 它用多个独立的 Redis Master 做多数派投票，提高部分节点故障时获取锁的可用性；本 Demo 的单节点 Lua 锁不是 RedLock，聚焦的是单节点内的锁生命周期和写保护。
- **Redis 主从复制集群不等于 RedLock 的多节点。** RedLock 要求的是相互独立的 Master，不能把一个主从复制集群的多个节点当成多个投票者。主从异步复制在故障切换时还可能丢锁。
- **随机 value 和 epoch 的作用不同。** RedLock 的随机 value 只解决“别删错/别续错别人的锁”，不提供先后顺序，无法充当 fencing token；本 Demo 的 epoch 提供顺序，但完整 fencing 语义需要下游资源校验。
- **本 Demo 的 epoch 也有边界。** 它保存在单个 Redis 中，主从切换时可能因异步复制回退，不是严格意义上的全局递增 Fencing Token。
- **两者可以组合。** 用 RedLock.net 负责多节点场景下的锁获取与续租，同时在业务写入侧引入 fencing token 校验；但严格要求旧持有者不能写外部资源时，仍需要资源侧支持或使用 ZooKeeper、etcd。

### 怎么选

| 业务场景 | 倾向方案 |
|------|------|
| 防止多个 Worker 重复执行定时任务 | Redis 单节点锁或 RedLock.net |
| 防止多个服务实例同时执行行情聚合 | Redis 锁 + 业务幂等，或本 Demo 的租约 + fencing 写入校验 |
| Redis 部分节点故障时仍需获取锁 | RedLock 多独立节点（LearnDLMUseRedLock.net 需补全多端点配置） |
| 严格要求旧持有者不能写入业务数据 | 下游资源校验 fencing token，或 ZooKeeper / etcd |
| 需要服务注册、发现和 Leader 选举 | ZooKeeper / etcd |

一句话总结：LearnDLMUseRedLock.net 学的是“**怎么用 RedLock.net 库获取一把互斥锁**”，本 Demo 学的是“**租约过期后旧 leader 怎么被 fencing 拦住**”。

## 可以做的实验

1. 把 `--lease-seconds` 改成 `2`，观察接管是否更快。
2. 把 `--lease-seconds` 改成小于 `--renew-seconds`，Demo 会启动失败，提醒 TTL 配置错误。
3. 把 `--cache-ms` 改大，观察查询侧看到的旧状态时间变长。
4. 在 `PauseAndAttemptStaleWriteAsync` 中临时去掉 token 校验，观察旧 leader 如何覆盖新状态。  
   只在本地 Demo 做这个实验，生产环境绝对不要这样做。

## 生产化检查清单

- 租约 TTL 必须明显大于续租间隔，给一次网络抖动留余量。
- 续租、释放、状态写入都必须校验 token。
- 状态写入必须有 fencing 校验，不能只依赖“我是 leader”这个本地判断。
- leader 接管时，通常还需要先从 Redis 读取已有状态并合并，避免新 leader 用较旧本地状态覆盖。
- 多副本部署时，确认消息队列是“每个实例收全量”还是“分区消费”。如果每个实例只消费部分消息，单写租约只解决写入冲突，不解决状态不完整。
- 查询侧缓存是 per-process 的；Pod 越多，Redis 回源次数可能越多。
- 高并发读缓存建议加 single-flight，避免缓存过期的瞬间大量请求同时击穿 Redis。
- 生产 Redis 可能是 Sentinel 或 Cluster。Cluster 下 Lua 多 key 需要同 slot/hash tag；不要假设单机 Redis 的 key 分布。
- 给租约获取、续租失败、fencing 拒写、leader 切换增加日志和指标。
- 用独立 Redis DB/实例和独立 key 前缀做 Demo，避免误操作生产数据。

## 这个 Demo 刻意没有做的事

- 没有实现业务状态合并策略；
- 没有实现批量状态写入（`BatchSetScript` 仅在上文给出扩展写法）；
- 没有实现真正的 Redis Sentinel/Cluster 客户端配置；
- 没有实现 single-flight 查询缓存；
- 没有接入消息队列。

这些都可以作为下一步练习：在保持“租约 + fencing”主逻辑不变的前提下，逐步补上生产系统需要的可靠性细节。
