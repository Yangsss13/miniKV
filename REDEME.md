# MiniKV

MiniKV 是一个基于 Go 的轻量级嵌入式 KV 存储组件，定位是 MiniKVX-Agent 的底层运行状态存储，同时也作为独立技术项目展示。

## v1 目标

- 内存 `map[string]string` 索引。
- `Set(key, value)` 写入。
- `Get(key)` 查询。
- `Delete(key)` 删除。
- WAL 追加写入。
- 服务启动时从 WAL 恢复。
- `sync.RWMutex` 保证并发安全。
- 单元测试覆盖核心读写和恢复流程。

## 暂不做

- LSM Tree。
- MVCC。
- Raft。
- 分布式复制。
- 复杂压缩。

## 面试钩子

- 为什么需要 WAL？
- 为什么是先写 WAL 再更新内存？
- Delete 为什么可以写 tombstone？
- 如果 WAL 文件越来越大怎么办？
- 为什么读写锁比互斥锁更合适？
- 服务重启后如何恢复内存状态？

