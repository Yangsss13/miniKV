# MiniKV

MiniKV 是一个基于 Go 实现的轻量级嵌入式 KV 存储组件，定位是 FlowPilot 的底层运行状态存储，同时也可以作为独立组件使用。

它不是数据库内核项目，也不主打“高性能分布式存储”。当前目标是小而完整：能跑、能测、能讲清楚 WAL、恢复、并发安全、TTL 过期删除和 WAL 压缩。

## 功能特性

- 基于 `map[string]string` 的内存索引。
- 支持 `Set`、`Get`、`Delete`。
- 支持 `SetWithTTL` 设置过期 key。
- 使用 JSON Lines 格式实现 WAL 追加日志。
- 服务启动时通过 replay WAL 恢复内存状态。
- 支持手动 Snapshot，启动时先加载 Snapshot，再 replay 后续 WAL。
- WAL 中记录 TTL 的绝对过期时间 `expire_at`，重启后仍能保持正确过期语义。
- 支持 `Get` 时惰性删除过期 key。
- 支持后台定期清理过期 key，清理间隔可配置。
- 支持手动 WAL compaction，解决日志文件持续增长问题。
- 支持按 WAL 文件大小自动触发 compaction。
- 使用 `sync.RWMutex` 保证并发访问安全。
- 提供单元测试、race 检测和基础 benchmark。
- 可用于保存 Agent / Workflow 的运行时 checkpoint。

## 基本用法

```go
store, err := minikv.Open("./data")
if err != nil {
    panic(err)
}
defer store.Close()

if err := store.Set("task:1", "running"); err != nil {
    panic(err)
}

value, ok := store.Get("task:1")
if ok {
    fmt.Println(value)
}

if err := store.Delete("task:1"); err != nil {
    panic(err)
}
```

设置 TTL：

```go
store.SetWithTTL("task:2", "pending", 10*time.Second)
```

自定义后台清理间隔：

```go
store, err := minikv.OpenWithOptions("./data", minikv.Options{
    CleanupInterval: time.Minute,
    AutoCompactMinBytes: 64 * 1024 * 1024,
})
```

## WAL 记录格式

MiniKV 使用 JSON Lines 作为 WAL 格式，一行表示一条操作记录：

```json
{"op":"set","key":"task:1","value":"running"}
{"op":"set","key":"task:2","value":"pending","expire_at":"2026-07-08T10:00:10Z"}
{"op":"del","key":"task:1"}
```

`SetWithTTL` 写入 WAL 时记录的是绝对过期时间 `expire_at`，而不是相对 TTL。这样可以避免服务重启后 key 被重新赋予完整 TTL，导致生命周期被错误延长。

## 写入流程

`Set` 和 `Delete` 都遵循“先写 WAL，再更新内存”的顺序：

```text
校验参数
加写锁
追加 WAL 记录
Sync 刷盘
更新 data/expires
释放写锁
```

如果 WAL 写入失败，内存不会更新。这样可以避免出现“当前进程里看到了新状态，但重启后无法恢复”的问题。

## 恢复流程

`Open(dir)` 会从 WAL 中恢复内存状态：

```text
创建空的 data/expires
打开 minikv.wal
如果存在 minikv.snapshot，先加载 snapshot 里的 data/expires
从 snapshot 记录的 wal_offset 继续读取 WAL
如果没有 snapshot，就从 WAL 开头读取
set：恢复 data 和可选 expire_at
del：删除 data 和 expires
将文件指针移动到 WAL 末尾，准备后续追加写
```

如果 replay 时发现 TTL 记录已经过期，MiniKV 会跳过该 key，不再恢复到内存中。

## TTL 过期策略

MiniKV 使用 `expires map[string]time.Time` 保存设置了 TTL 的 key 的绝对过期时间。

当前实现结合了两种过期删除策略：

- 惰性删除：`Get` 时检查 key 是否过期，如果已过期，就删除 `data` 和 `expires`，并返回不存在。
- 定期删除：后台 cleaner 定期扫描 `expires`，主动清理过期 key。

定期删除扫描的是 `expires`，不是全量 `data`。这样可以跳过所有永久 key，减少扫描范围。

当前版本仍然会全量扫描 `expires`。如果 TTL key 数量很大，后续可以优化为：

- 分批扫描。
- 抽样扫描。
- 最小堆。
- 时间轮。

## Snapshot

`Snapshot()` 会把当前仍有效的 `data/expires` 写入 `minikv.snapshot`，并记录当前 WAL offset：

```text
加写锁
获取当前 WAL offset
复制当前有效 data/expires
写入临时 snapshot 文件
Sync 临时文件
用临时文件替换旧 snapshot
释放写锁
```

Snapshot 只代表某一刻的状态。Snapshot 之后的新写入仍然记录在 WAL 中，因此恢复时需要先加载 snapshot，再 replay `wal_offset` 之后的 WAL。

如果执行 `Compact()` 重写 WAL，旧 snapshot 里的 `wal_offset` 会失效，所以 MiniKV 会删除旧 snapshot，让下一次恢复从 compact 后的新 WAL 开始。

## WAL Compaction

WAL 是追加写入的，如果一直保留所有历史操作，文件会越来越大，启动 replay 也会越来越慢。

`Compact()` 会根据当前内存状态重写 WAL：

```text
加写锁
跳过已删除 key
跳过已过期 TTL key
将当前仍有效的 key 写入临时 WAL
Sync 临时 WAL
关闭旧 WAL
用临时 WAL 替换旧 WAL
重新打开 WAL，并移动到文件末尾
释放写锁
```

Compaction 后的新 WAL 表示的是“当前仍然有效的最终状态”，不是完整历史。因此已经删除的 key 不需要再写 tombstone。

Compaction 必须持有写锁，因为它需要基于 `data/expires` 生成一个一致的状态快照。如果同时发生 `Set`、`Delete`、惰性删除或后台 cleaner 删除，新 WAL 就可能和真实状态不一致。

如果设置了 `Options.AutoCompactMinBytes`，MiniKV 会在 `Set`、`SetWithTTL`、`Delete` 或 `Batch` 成功后检查 WAL 文件大小，超过阈值时自动触发 `Compact()`。阈值小于等于 0 表示关闭自动 compaction。

## 测试

运行单元测试：

```bash
go test ./...
```

运行 race 检测：

```bash
go test -race ./...
```

当前测试覆盖：

- `Set/Get/Delete`。
- 空 key 校验。
- `Close` 后拒绝写入。
- WAL 重启恢复。
- TTL 过期。
- TTL 从 WAL 恢复。
- 后台定期删除。
- Snapshot + 后续 WAL 恢复。
- Batch 原子应用、非法 Batch 拒绝和重启恢复。
- WAL checksum 不一致拒绝恢复、尾部半写截断。
- WAL compaction。
- 自动 compaction。
- 同一数据目录重复 Open 拒绝与 Close 后重新 Open。
- checkpoint 关闭后恢复。
- 并发 `Set/Get`。

## Benchmark

运行 benchmark：

```bash
go test -bench BenchmarkStore -benchmem -run none -count=1 .
```

2026-07-15 本地结果（Windows/amd64，13th Gen Intel Core i9-13980HX）：

```text
BenchmarkStoreSet-32                     368326 ns/op      774 B/op      8 allocs/op
BenchmarkStoreGet-32                         69.18 ns/op    13 B/op      1 allocs/op
BenchmarkStoreSetWithTTL-32              311708 ns/op      916 B/op      7 allocs/op
BenchmarkStoreBatch-32                   381909 ns/op     1867 B/op     18 allocs/op
BenchmarkStoreCompact-32               14647385 ns/op     8680 B/op     88 allocs/op
BenchmarkStoreRecoverFromFullWAL-32     3120641 ns/op   921029 B/op  14057 allocs/op
BenchmarkStoreRecoverFromSnapshot-32    1782241 ns/op   389011 B/op   3224 allocs/op
```

`Set`、`SetWithTTL` 和 `Batch` 都会写 WAL 并调用 `Sync` 刷盘，所以写入明显慢于 `Get`。这是当前版本为了恢复可靠性做出的取舍。Snapshot 恢复先加载状态文件，再 replay 少量后续 WAL，因此在该样本下比全量 WAL replay 更快、分配更少。

## Agent Checkpoint 示例

MiniKV 可以用来保存任务执行过程中的轻量运行时状态。例如 Agent 执行任务时，可以用任务 ID 作为 key 保存当前步骤：

```text
checkpoint:task:42 -> {"task_id":"task:42","current_step":2,"status":"running"}
```

服务重启后重新 `Open` MiniKV，即可读取 checkpoint，判断任务恢复时应该从哪个步骤继续。MySQL 仍然保存任务、步骤、日志等业务事实，MiniKV 只保存运行时恢复所需的小状态。

## 最终 v2 状态

MiniKV 本体已收口为最终可投递版。

已完成：

- Batch。
- Snapshot + 增量 WAL。
- WAL checksum。
- 尾部半写截断。
- 自动 Compaction。
- 数据目录独占。
- checkpoint 存储示例。
- Batch、Snapshot 恢复和全量 WAL replay 专项 benchmark。

FlowPilot 主执行流程中的 checkpoint 保存与恢复属于主业务项目集成工作，不再阻塞 MiniKV 本体收口。MiniKV 仍不做 LSM Tree、MVCC、Raft 和分布式复制。

## 当前限制

- WAL 使用 JSON Lines，便于阅读和调试，但不如二进制格式紧凑。
- 每次写入都调用 `Sync`，提高恢复语义，但写性能较低。
- 定期删除目前全量扫描 `expires`。
- Snapshot 需要手动触发，暂未根据 WAL 文件大小或恢复成本自动生成。
- 当前已提供 Agent checkpoint 存储示例，尚未在 FlowPilot 主流程中接入真实恢复逻辑。
- 最终 v2 仍不实现 LSM Tree、MVCC、Raft 和分布式复制。
