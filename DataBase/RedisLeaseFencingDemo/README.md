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
- 没有实现批量状态写入；
- 没有实现真正的 Redis Sentinel/Cluster 客户端配置；
- 没有实现 single-flight 查询缓存；
- 没有接入消息队列。

这些都可以作为下一步练习：在保持“租约 + fencing”主逻辑不变的前提下，逐步补上生产系统需要的可靠性细节。
