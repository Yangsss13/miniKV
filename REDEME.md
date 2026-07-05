# MiniKV v1 / v1.5 设计

MiniKV 的定位是轻量级嵌入式 KV 存储组件。v1 先证明 `map + WAL + recovery + lock` 这条主链路，v1.5 再补 TTL、过期删除、compaction 和 benchmark，让它更适合放进简历。

## 核心 API

```go
type Store struct {
    // 内部维护内存索引、WAL 文件句柄和读写锁。
}

func Open(path string) (*Store, error)
func (s *Store) Set(key string, value string) error
func (s *Store) Get(key string) (string, bool)
func (s *Store) Delete(key string) error
func (s *Store) Close() error
```

v1.5 可以扩展：

```go
func (s *Store) SetWithTTL(key string, value string, ttl time.Duration) error
func (s *Store) Compact() error
```

## WAL 记录格式

v1 使用 JSON Lines，便于调试和理解。

```json
{"op":"set","key":"task:1","value":"running"}
{"op":"del","key":"task:1"}
```

v1.5 可增加过期时间字段：

```json
{"op":"set","key":"task:1","value":"running","expire_at":1780000000}
{"op":"del","key":"task:1"}
```

## 写入流程

1. 获取写锁。
2. 将操作追加到 WAL。
3. 刷盘。
4. 更新内存 map。
5. 释放写锁。

## 恢复流程

1. 打开 WAL 文件。
2. 从头读取每一行。
3. 如果是 `set`，写入内存 map。
4. 如果是 `del`，从内存 map 删除。
5. 读完后 Store 进入可用状态。

## TTL 设计

v1.5 的 TTL 不追求复杂，只做两种删除策略：

1. 惰性删除：`Get` 时发现 key 已过期，删除内存状态并返回不存在。
2. 定期删除：后台 ticker 定期扫描一部分或全部 key，清理过期数据。

注意：过期删除是否写 WAL 要保持语义清晰。为了恢复后一致，过期删除可以追加 `del` 记录；如果暂时不写，也必须在 replay 后根据 `expire_at` 再过滤过期 key。

## Compaction 设计

WAL 会持续增长，v1.5 需要提供手动 compaction：

1. 获取写锁，阻止新的写入。
2. 将当前未过期的内存状态写入临时 WAL 文件。
3. 刷盘并关闭临时文件。
4. 原子替换旧 WAL。
5. 重新打开 WAL，继续追加。

这能回答面试里的关键问题：WAL 文件无限增长怎么办？

## v1 测试点

- Set 后可以 Get。
- Delete 后 Get 不到。
- Close 后重新 Open 能恢复数据。
- Delete 的数据重启后不会恢复。
- 并发 Set/Get 不发生数据竞争。

## v1.5 测试点

- TTL 到期后 Get 不到。
- 未到期 key 可以正常 Get。
- 重启后已过期 key 不恢复。
- Compaction 后数据仍正确。
- Compaction 后 WAL 体积或记录数减少。
- Benchmark 覆盖 Set/Get/Delete 基础性能。
