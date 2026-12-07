# lsmkv — Go 1.27 标准库实现的 MVCC LSM 键值引擎

本目录是任务交付物：一个只依赖 **Go 1.27 标准库** 的预写日志（WAL）+ LSM/SST
键值引擎、完整离线测试和设计文档。

- 实现：根包 `lsmkv`
- 离线测试：`*_test.go`，使用内置 `MemoryFS`，不需要网络、外部服务或 CGO
- 设计说明：[`docs/DESIGN.md`](docs/DESIGN.md)
- 压缩策略论证与旧清单升级提示：见下文和设计文档

## 运行测试

```bash
make test          # 等价于 go test -count=1 ./...
make race          # 竞态检测
make vet           # go vet
make fmt           # gofmt -w *.go

# 也可以直接运行：
go test ./...
go test -count=1 ./...
go test -race ./...
go vet ./...
gofmt -w *.go
```

`go.mod` 只有 `module lsmkv` 和 `go 1.27`，没有任何第三方依赖。

## 快速使用

```go
package main

import (
	"fmt"
	"log"

	"lsmkv"
)

func main() {
	db, err := lsmkv.Open(lsmkv.Options{
		Dir:        "/tmp/lsmkv-demo",
		FS:         lsmkv.OSFS{}, // 零值 nil 也会使用 OSFS
		SyncWrites: true,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	if err := db.Put([]byte("k1"), []byte("v1")); err != nil {
		log.Fatal(err)
	}
	if err := db.Delete([]byte("k1")); err != nil {
		log.Fatal(err)
	}

	if v, ok, err := db.Get([]byte("k1")); err != nil {
		log.Fatal(err)
	} else {
		fmt.Printf("value=%q ok=%v\n", v, ok) // value="" ok=false
	}

	snap, err := db.NewSnapshot()
	if err != nil {
		log.Fatal(err)
	}
	defer snap.Close()

	it, err := db.NewIterator(
		lsmkv.WithRange([]byte("a"), []byte("z")), // [a, z)，左闭右开
	)
	if err != nil {
		log.Fatal(err)
	}
	defer it.Close()
	for it.Valid() {
		fmt.Printf("%s=%s\n", it.Key(), it.Value())
		it.Next()
	}
	if err := it.Error(); err != nil {
		log.Fatal(err)
	}
}
```

原子批次使用 `Apply`。一个批次中的条目获得连续序号；同一键在同一批次中出现
多次时，后面的条目序号更大并最终生效：

```go
err := db.Apply([]lsmkv.WriteOp{
	lsmkv.PutOp([]byte("a"), []byte("x")), // seq = start
	lsmkv.PutOp([]byte("b"), []byte("y")), // seq = start+1
})
```

## 可注入文件系统与崩溃测试

引擎所有持久化文件访问都经过 `lsmkv.FS`：

```go
type FS interface {
	OpenFile(name string, flag int, perm os.FileMode) (File, error)
	Remove(name string) error
	Rename(oldName, newName string) error
	MkdirAll(name string, perm os.FileMode) error
	Stat(name string) (FileInfo, error)
	ReadDir(name string) ([]string, error)
	SyncDir(name string) error
}
```

生产实现是 `lsmkv.OSFS{}`。测试可使用 `lsmkv.NewMemoryFS()`：

```go
mem := lsmkv.NewMemoryFS()
db, _ := lsmkv.Open(lsmkv.Options{Dir: "/data", FS: mem, SyncWrites: true})
db.Put([]byte("k"), []byte("v"))

// 模拟崩溃：保留所有已 Sync 字节，再保留 10 字节未同步前缀；
// 目录元数据回退到最近一次 SyncDir 检查点。
mem.CrashWithPrefix(10)

db2, _ := lsmkv.Open(lsmkv.Options{Dir: "/data", FS: mem, SyncWrites: true})
```

`MemoryFS.RemovedPaths()` 记录所有 `Remove` 路径，用于验证压缩输入文件的延迟
删除。测试中的 `faultFS`/`blockingFlushFS` 包装器演示了如何注入 SST 写错误、
SST Sync 后崩溃、清单提交后 WAL 删除前崩溃，以及刷盘阻塞期间的并发读。

## 主要 API

| API | 说明 |
| --- | --- |
| `Open(Options) (*DB, error)` | 打开或创建数据库，执行恢复、清单校验和 SST 校验 |
| `DB.Put(key, value)` | 单条目写批次 |
| `DB.Delete(key)` | 单条目删除批次，始终写 WAL 墓碑 |
| `DB.Apply([]WriteOp)` | 提交一个原子批次，分配连续序号 |
| `DB.Get(key)` | 读取最新已提交视图 |
| `DB.NewSnapshot()` | 固定到上一个完整提交批次的序号 |
| `Snapshot.Get` / `Snapshot.NewIterator` / `Snapshot.Close` | 快照读 |
| `DB.NewIterator(...IteratorOption)` | 最新视图迭代器 |
| `WithStart` / `WithEnd` / `WithRange` | 字节序、左闭右开边界 |
| `Iterator.Seek` | 定位到 `>= target` 的第一个可见键 |
| `DB.Flush()` | 冻结活动内存表，写 SST、原子更新清单、删除对应 WAL |
| `DB.Compact()` | 全量分层压缩到最底层，并按存活快照裁剪版本/墓碑 |
| `DB.DebugVersions(key)` | 只读诊断：列出键在内存表和各层 SST 中的序号、类型、位置 |
| `MemoryFS` | 内存 FS、崩溃前缀、目录回退和删除记录 |

错误判断使用标准 `errors.Is`：

```go
_, err := lsmkv.Open(opts)
if errors.Is(err, lsmkv.ErrCorrupt) {
	var ce *lsmkv.CorruptError
	if errors.As(err, &ce) {
		fmt.Println(ce.File, ce.Offset) // 损坏文件名和偏移
	}
}
if errors.Is(err, lsmkv.ErrUnsupportedVersion) {
	// 更高格式版本；Open 不会修改文件。
}
```

`CorruptError.Error()` 只包含文件名、偏移、CRC/格式原因和序号，不包含键或
值内容。

## 磁盘布局（实现自定义部分）

```text
<Dir>/
  MANIFEST                 # 当前清单，格式版本 2；旧的版本 1 可读取
  MANIFEST.tmp             # 原子切换时的临时文件
  WAL/
    wal-000001.log         # 固定题目格式的 WAL 记录
    wal-000002.log
  SST/
    sst-000001.sst         # 魔数 + 版本 + 条目 + 整体 CRC32
    sst-000002.sst
```

WAL 记录格式严格使用题目固定格式；三条固定样例的十六进制和长度由
`wal_fixture_test.go` 逐字节锁定。

## 恢复语义摘要

- 完整记录按顺序回放；序号不大于清单 `DurableSeq` 的 WAL 条目跳过。
- 仅编号最大的 WAL 允许撕裂尾部：
  - 头部不足 8 字节；
  - 头声明长度超过剩余字节；
  - 正文 CRC 不符且该记录后没有任何字节；
  都视为未完成尾部，重新打开时截到最后一条完整记录末尾。
- CRC 不符但后面仍有字节，或非最新 WAL 出现撕裂，返回包装
  `ErrCorrupt` 的 `*CorruptError`，且不修改文件。
- 清单未引用的 SST 在打开时清理；清单引用但缺失或校验失败的 SST 返回
  `ErrCorrupt`。
- 遇到高于实现支持的清单/SST 格式版本，返回 `ErrUnsupportedVersion`，
  打开过程不改动文件。

## ⚠️ 清单版本升级与降级提示

当前清单格式版本是 **2**，新增了已落盘最大序号字段。实现仍能读取**版本 1**
清单：版本 1 没有该字段时，取其所列 SST 中的最大序号。下一次清单更新
（`Flush` 或 `Compact`）会通过临时文件 + rename + 目录 fsync 原子写成版本 2。

**升级到版本 2 后，只认识清单版本 1 的旧版本程序将拒绝打开该目录
（`ErrUnsupportedVersion`）。** 因此：

1. 升级二进制前备份数据目录；
2. 不要在升级后用旧版本程序打开同一目录；
3. 若需要回滚二进制，应同时使用升级前的备份恢复数据目录，而不是让旧程序
   直接读取已写成版本 2 的 `MANIFEST`。

## 测试覆盖

| 文件 | 覆盖内容 |
| --- | --- |
| `wal_fixture_test.go` | 三条固定样例逐字节、72→67 截断、第二条损坏、第三条尾部损坏 |
| `wal_multi_test.go` | 多个 WAL 时只有最新段允许撕裂 |
| `engine_test.go` | CRUD、重开、快照、批次原子性、同键重复、迭代器边界/Seek、并发 |
| `snapshot_iterator_test.go` | 快照的多个迭代器各自持有 Version 引用，关闭迭代器不释放快照 |
| `compaction_test.go` | 题目给出的快照压缩场景、墓碑回收、迭代器 pin 文件延迟删除 |
| `delete_test.go` | 从未写过的键也写墓碑、墓碑遮蔽低层值 |
| `manifest_internal_test.go` | 清单 v1→v2 升级、高版本拒绝、SST 缺失/CRC 损坏、孤儿 SST 清理 |
| `crash_test.go` | `SyncWrites` 开/关、未同步前缀必须是写前缀、目录元数据回退 |
| `fault_test.go` | SST 写错误后冻结内存表不丢、重试成功、两个刷盘崩溃点 |
| `flush_read_test.go` | 刷盘阻塞期间冻结内存表和迭代器仍可读 |
| `auto_flush_test.go` | 达到内存表阈值后的自动轮转、后台刷盘和重开完整性 |

## 设计与压缩策略

完整架构、并发生命周期、引用计数、崩溃顺序和压缩策略论证见
[`docs/DESIGN.md`](docs/DESIGN.md)。

本实现选择**分层（Leveled）压缩**：Flush 输出 L0 SST；`Compact` 将当前所有
层合并到最底层 `BottomLevel=2`，并依据存活快照序号保留版本、按三个条件丢弃
删除标记。文档同时说明了为什么“按文件数/大小分组的 Size-Tiered 方案”在大量
覆盖写同一批键时会先在读取扇出和版本/文件堆积处失控。
