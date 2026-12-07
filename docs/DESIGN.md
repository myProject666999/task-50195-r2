# lsmkv 设计说明

本文档说明实现的格式、恢复、并发、压缩和崩溃模型。根包 `lsmkv` 仅使用 Go
1.27 标准库；所有持久化访问都经过 `FS` 接口。

## 1. 总体结构

```text
DB
├── commitMu          串行化批次序号分配与 WAL 追加
├── mu                保护 closed / nextSeq / visibleSeq / active / jobs / version / manifest
├── fileMu            串行化 SST+清单的文件集合切换
├── compactionMu      串行化 Compact
├── snapshots         存活快照序号注册表
├── wal               当前追加中的 WAL 段
├── active            活动内存表（MVCC，保留全部版本）
├── jobs              已冻结、正在或等待刷盘的 memtable/WAL 任务
├── version           当前清单对应的不可变 SST 集合（带引用计数）
└── fs                OSFS 或测试用 MemoryFS
```

一个写入批次的路径是：

1. `Apply` 校验操作并取得 `commitMu`；
2. 以 `db.nextSeq` 为起始序号编码一条 WAL 记录；
3. 通过 `FS` 追加 WAL；`SyncWrites=true` 时立即 `File.Sync`；
4. 在 `db.mu` 下把批次的全部 MVCC 条目插入活动内存表；
5. 推进 `nextSeq` 和 `visibleSeq`；
6. 若达到 `MaxMemTableBytes`，轮转活动内存表/WAL，并异步执行刷盘任务。

批次的所有内存插入都在同一个 `db.mu` 写临界区内完成。新快照只能在该临界区外
读取 `visibleSeq`，因此不可能看到“WAL 已写、批次只插入一半”的中间状态。序号 3
开始的两条目批次提交前，快照序号仍是 2；提交后最新快照序号是 4。不存在序号为
3 的用户快照。

## 2. WAL 固定格式

WAL 文件名由实现定义为 `WAL/wal-000001.log`、`WAL/wal-000002.log` 等；记录
格式严格固定。

```text
记录 = Header(8 bytes) + Body

Header:
  uint32 LE  BodyLength
  uint32 LE  CRC32-IEEE(Body)

Body:
  uint64 LE  StartSeq
  uvarint    EntryCount
  Entry[EntryCount]:
    byte     Kind            // 1=Put, 0=Delete
    uvarint  KeyLength
    bytes    Key
    if Kind == 1:
      uvarint ValueLength
      bytes   Value
```

批次内第 `i` 个条目序号为 `StartSeq + i`；下一条记录的 `StartSeq` 等于上一条
`StartSeq + EntryCount`。

三条固定样例由 `TestFixedWALRecordsMatchSpecification` 逐字节断言：

| 记录 | 起始序号 | 内容 | 长度 |
| --- | --- | --- | --- |
| 1 | 1 | `k1=v1` | 24 |
| 2 | 2 | 删除 `k1` | 21 |
| 3 | 3 | `a=x`（seq 3）、`b=y`（seq 4） | 27 |

三者拼接为 72 字节。

### 2.1 尾部撕裂判定

扫描器从偏移 0 开始顺序解析，维护 `CompleteEnd`（最后一条完整且校验通过的记录
末尾）：

- 剩余字节不足 8：尾部不完整；
- 头中的 `BodyLength` 使 `Header+Body` 超出文件：尾部不完整；
- CRC 不匹配且按头声明的记录末尾正好等于文件末尾：最后一条记录是撕裂尾部；
- CRC 不匹配但该记录之后仍有字节：`ErrCorrupt`；
- Body 的 uvarint/长度/类型非法且 CRC 已通过：`ErrCorrupt`。

打开数据库时，只有编号最大的 WAL 允许 `allowTorn=true`。较旧 WAL 出现任何
撕裂都会返回 `*CorruptError`。可恢复的最新 WAL 会被截断到 `CompleteEnd`，并
对截断文件执行 Sync。

72 字节截到 67 字节时，第三条记录需要 27 字节但只剩 22 字节，因此恢复前两条
记录，文件截到 45 字节，`nextSeq=3`。翻转第二条正文而保留第三条时，损坏记录
后面还有第三条，打开失败且不写任何文件；只翻转第三条正文时按尾部撕裂处理。

## 3. SST 与清单格式

SST 和清单都以 8 字节魔数开头，随后是 uvarint 格式版本，末尾是覆盖前面全部
字节的 CRC32-IEEE（4 字节小端）。

### 3.1 SST

```text
SST =
  Magic(8) = "LSM-SST-"
  uvarint FormatVersion = 1
  uvarint EntryCount
  Entries（按 Key 升序、同 Key 按 Seq 降序）:
    string Key          // uvarint 长度 + 字节
    uvarint Seq
    byte   Kind         // 0=Delete, 1=Put
    if Kind == 1: string Value
  uint32 LE CRC32
```

打开 SST 时先检查魔数和版本；版本高于 `SSTFormatVersion` 返回
`*VersionError`（包装 `ErrUnsupportedVersion`）。随后校验尾部整体 CRC，再解码
全部条目。缺失、不可读或校验失败统一包装为带文件名和偏移的 `*CorruptError`。

SST 在打开时把条目载入内存；`Table` 本身不可变，并参与 Version/Table 引用计
数。

### 3.2 清单

```text
MANIFEST =
  Magic(8) = "LSM-MAN-"
  uvarint FormatVersion
  if Version >= 2: uvarint DurableSeq
  uvarint SSTCount
  SSTMeta[]:
    string Name
    uvarint Level
    uvarint MinSeq
    uvarint MaxSeq
  uint32 LE CRC32
```

当前清单版本是 **2**。版本 1 没有 `DurableSeq`；读取版本 1 时取所列 SST 的
`MaxSeq` 最大值作为已落盘序号。下一次 `Flush` 或 `Compact` 提交清单时，总是
编码为版本 2。

清单切换严格使用：

```text
写 MANIFEST.tmp → Write 完整内容 → File.Sync → Close
→ FS.Rename(MANIFEST.tmp, MANIFEST)
→ FS.SyncDir(<Dir>)
```

这保证清单要么是旧版本，要么是完整的新版本，不会出现半份清单。

## 4. 打开与恢复顺序

`Open` 刻意先做所有只读校验，再做恢复修改：

1. 创建数据目录、`WAL/`、`SST/`（通过注入的 FS）。
2. 读取并解码 `MANIFEST`；处理版本门和 CRC。
3. 打开清单引用的每个 SST，校验版本和整体 CRC。
4. 列出并扫描全部 WAL；此时不截断、不删除。
5. 校验全部通过后：
   - 删除清单未引用的 SST；
   - 删除遗留的 `MANIFEST.tmp`；
   - 截断最新 WAL 的撕裂尾部；
   - 回放 WAL：`Seq <= Manifest.DurableSeq` 的条目跳过；
   - 较旧 WAL 中仍有 `Seq > DurableSeq` 的条目放入恢复刷盘任务；
   - 较旧 WAL 的全部序号都已落盘时，删除该遗留 WAL（覆盖“清单已提交、WAL
     尚未删除”的崩溃点）；
   - 打开或创建编号最大的 WAL 作为活动段；
   - 若清单原本不存在，写入一个空的版本 2 清单。
6. 构造当前 `Version` 和 `DB`。

因此，清单引用的 SST 缺失或损坏会在任何 WAL 截断/清理之前返回
`ErrCorrupt`；高版本文件也不会被改动。

### 4.1 崩溃模型

`MemoryFS` 为每个文件维护：

- 全部写入字节 `data`；
- 已 Sync 前缀长度 `synced`。

`CrashWithPrefix(n)` 对每个文件保留：

```text
data[:synced] + data[synced : synced + min(n, len(data)-synced)]
```

即“已同步字节 + 一段可指定长度的未同步前缀”。未同步部分保留的是前缀，所以
`SyncWrites=false` 时崩溃后恢复出的状态一定是某个已提交写入前缀，不会出现
后写键存在而先写键缺失。

目录节点维护最近一次 `SyncDir` 的子项检查点。崩溃时，执行过 `SyncDir` 的目
录恢复到检查点；创建、重命名、删除在目录同步前均可回退。测试
`TestMemoryFSDirectoryOperationsRollBackBeforeDirectorySync` 锁定该行为。

## 5. 刷盘顺序与崩溃等价性

刷盘由 `executeFlush` 执行，顺序与题目要求一致：

1. **SST 写完并同步**：编码 memtable 全部 MVCC 版本，写 `SST/sst-xxxxxx.sst`，
   `File.Sync`，关闭，并 `SyncDir(SST/)` 持久化目录项；
2. **清单记录 SST 与已落盘最大序号**：把新 `SSTMeta`（Level=0、Min/Max Seq）
   追加到清单，`DurableSeq = max(old, 本 memtable 最大序号)`，原子切换清单并
   Sync 数据目录；
3. **之后删除对应 WAL**。

三步之间任意崩溃，重开结果相同：

| 崩溃位置 | 持久状态 | 重开行为 |
| --- | --- | --- |
| SST 写/同步期间或之后、清单提交前 | 新 SST 可能存在但未被清单引用；WAL 完整 | 未引用 SST 被清理；WAL 回放全部未落盘批次 |
| 清单原子切换后、WAL 删除前 | 清单和 SST 已持久，WAL 仍在 | 清单 `DurableSeq` 之前的 WAL 条目跳过；覆盖的旧 WAL 被清理；序号从最大值之后继续 |
| WAL 删除后 | 清单/SST 完整，WAL 消失 | 直接从清单/SST 恢复 |

`TestCrashAfterSSTSyncBeforeManifestRecoversWAL` 和
`TestCrashAfterManifestBeforeWALDeleteSkipsOldWALAndContinuesSequence`
用包装 FS 在指定点调用 `MemoryFS.Crash` 并中止刷盘，再用同一内存 FS 重新
`Open` 验证。

刷盘时 SST 写入返回错误：SST 可能是部分文件，但清单尚未切换；冻结的
`flushJob` 及其 memtable 仍在 `DB.jobs` 中，`DebugVersions` 和读视图仍能看
到它。后续写入使用轮转后的新活动 memtable/WAL，可以成功；清除故障后再次
`Flush` 会幂等重试。`TestFlushWriteErrorKeepsFrozenMemtableAndRetrySucceeds`
覆盖该路径。

## 6. 读取、快照与迭代器

### 6.1 MVCC 可见性

每个版本都有全局唯一序号。读视图包含：

- 固定 cutoff `seq`；
- 创建视图时的活动 memtable 和所有 pending flush memtable 指针；
- 当前不可变 `Version`（SST 集合）。

`ReadView.get(key)` 在所有 memtable/SST 中选择 `Seq <= cutoff` 的最大序号版
本。若该版本是删除标记，返回“不存在”；删除标记与“从未写过”在 Get 结果上都
是 missing，但诊断接口仍能看到墓碑位置。

`DB.Get` 使用 `visibleSeq` 的临时视图；`Snapshot` 永久持有一个 cutoff 和
`Version` 引用，直到 `Close`。

### 6.2 迭代器

迭代器把每个有序来源包装为游标，并用 `container/heap` 做 k-way 归并。排序键
为：

```text
Key 字节升序；同 Key 时 Seq 降序
```

归并时：

1. 跳过 `Seq > view.seq` 的版本；
2. 对每个用户键，第一个满足 cutoff 的版本就是最新可见版本；
3. 若它是删除标记，消费该键的全部版本并跳过；
4. 否则输出该 Put；
5. `[Start, End)` 在游标 Seek 和输出阶段双重执行，`End` 为排他上界。

`Seek(target)` 会把所有游标定位到 `>= max(target, Start)`，再重新归并。

memtable 来源在创建迭代器时复制并排序当前全部条目，因此之后的写入不影响迭
代器；SST 条目不可变，迭代器通过 `ReadView -> Version -> Table` 持有文件版本
引用。

## 7. 文件引用与延迟删除

`Version` 和 `Table` 都使用原子引用计数：

- `newVersion(tables)` 把 Version 的数据库所有者引用计为 1，并为每个 Table
  增加一个 Version 引用；
- 快照/迭代器创建时 `Version.retain()`，关闭时 `release()`；
- Version 引用归零后，释放它持有的每个 Table 引用；
- 压缩替换旧文件时，先把旧 `Table` 标记为 obsolete，再切换 `DB.version` 并
  释放数据库对旧 Version 的所有者引用；
- 只有 Table 引用归零且 obsolete 时才调用 `FS.Remove`。

因此，压缩完成后，如果迭代器或快照仍持有旧 Version，输入 SST 不会被删除；
最后一个引用者关闭后，删除同步发生。
`TestCompactionDefersInputFileDeletionUntilIteratorClosed` 通过
`MemoryFS.RemovedPaths()` 和 `Stat` 验证：

- `Compact` 返回后、`it.Close()` 前，`sst-000001.sst` 仍存在且不在删除记录；
- `it.Close()` 后出现对该路径的 `Remove`，且 `Stat` 失败；
- 压缩输出和数据库读取仍正确。

刷盘阻塞测试 `TestFrozenMemTableReadableWhileFlushBlocked` 验证 SST 写入被
阻塞时，`Get`、快照和迭代器仍能读到冻结内存表。

## 8. 压缩与快照感知 GC

### 8.1 选择的策略：分层压缩（Leveled）

实现选择**分层压缩**，当前公开的 `Compact` 执行一次完整的 major compaction：

- Flush 输出位于 `L0`；
- `Compact` 先 `Flush` 所有 memtable；
- 然后合并当前 Version 中所有层的全部 SST；
- 按存活快照裁剪后，输出一个位于 `BottomLevel=2` 的 SST（若无存活条目则
  输出空清单）；
- 原子写新清单，切换 Version，旧输入文件按引用计数延迟删除。

选择该策略的原因：

1. 序号全局单调，所有文件中的版本都可按 `(Key, Seq)` 统一归并，完整分层合
   并实现简单且正确；
2. 题目规定的墓碑丢弃条件依赖“输出在最底层”和“更低层没有该键版本”；全量
   合并到最底层后，这两个条件可以直接成立，不需要维护复杂的跨层键范围；
3. 快照保留规则可以在一次分组扫描中精确实现；
4. 清单中的 `Level` 和 SST `MinSeq/MaxSeq` 已为将来增量 leveled compaction
   保留元数据。

代价是 `Compact` 会重写全部仍保留的版本，写放大高于增量分层；对于本任务的
离线规模和正确性优先目标，这是可接受的。

### 8.2 版本保留算法

设所有存活快照序号的最小值为 `m`（无快照时不存在 `m`）。对每个键的降序版
本组：

- **有快照**：
  - 所有 `Seq > m` 的版本保留；这是比最旧快照更新的版本；
  - 第一个 `Seq <= m` 的版本是最旧快照可见的最新版本，作为边界候选；
  - 边界是 Put 则保留；边界是 Delete 且满足墓碑丢弃条件时可丢弃；
  - 更老的版本全部丢弃。
- **无快照**：
  - 只考虑最新版本；
  - 最新版本是 Put 时保留；
  - 最新版本是 Delete 且三个丢弃条件满足时，整个键的版本都可消失。

删除标记只有同时满足以下条件才能丢弃：

1. 压缩输出落在最底层；
2. 更低层没有该键的任何版本（全量合并意味着所有旧层都已进入本次输入）；
3. 没有序号小于该删除标记序号的存活快照。

题目样例的执行过程：

1. `a=1` seq1、`a=2` seq2；
2. 在 seq2 创建快照 `snap`；
3. `a` 删除 seq3；`b=4` seq4；
4. 第一次 `Compact` 时 `m=2`：
   - `a@3` 是 `Seq > 2` 的墓碑，且存在快照 `2 < 3`，不能丢弃；
   - `a@2` 是边界 Put，保留；
   - `a@1` 丢弃；
   - 输出中 `a` 恰有 seq2 Put 和 seq3 Delete；
5. `snap.Get(a)` 读到 `2`；最新 `Get(a)` 被 seq3 墓碑遮蔽，返回 missing；
6. 释放快照后第二次 `Compact`：无快照，`a` 最新版本是底层墓碑且无更低版本、
   无快照阻挡，`a` 的所有版本消失；`b@4` 保留。

对应测试为 `TestCompactionSnapshotRetentionScenario`，并在关闭数据库后重开
验证持久状态。

### 8.3 与迭代器视图的关系

压缩输出的 GC 只依据注册的 `Snapshot` 序号；普通迭代器通过其固定 `Version`
 pin 住压缩前文件。即使压缩算法在新输出中裁剪了某些版本，旧迭代器仍读取旧
文件，直到关闭。这样不需要把每个迭代器序号都纳入压缩 GC 决策，也不会破坏
“创建时固定读视图”的语义。

## 9. 为什么不选按文件数分组的 Size-Tiered

另一种常见方案是 Size-Tiered / 按文件数分组：把大小或文件数相近的 SST 分到
同一 tier，攒够一组后合并。它在键空间不断增长、写入键分散时通常写放大较低。
但在**大量覆盖写同一批键**的场景下，它会先在以下位置失控：

1. **读取扇出和归并成本先失控**：每次 Flush 都生成覆盖同一批键范围的 SST；
   在分组触发前，N 个文件包含同一批热键的多个版本。`Get` 必须在多个表中
   比较序号，迭代器的堆中也有 N 个同键来源；诊断接口列出的每键版本数随未
   合并文件数线性增长。
2. **快照会放大保留压力**：若存在旧快照，组内许多旧版本和墓碑不能裁剪；
   分组压缩可能只合并部分文件，较新的重叠文件仍留在其他组，同键重复版本继
   续累积。
3. **压缩积压后出现尖峰**：按文件数阈值触发时，一次合并要处理大量完全重叠
   的小文件；虽然唯一键数量没有增长，但 MVCC 版本总量、读取内存和合并 CPU
   会先达到上限，随后才表现为磁盘空间/写放大问题。

Leveled 全量压缩通过每次压缩后把同键历史收敛到受快照约束的最小集合，避免
重叠文件长期堆积；其代价是重写量，适合本任务强调的恢复、快照和可验证性。

## 10. 错误信息与数据隔离

引擎没有日志输出组件。所有返回错误只允许包含：

- 文件路径/文件名；
- WAL/SST/清单偏移；
- 序号、格式版本、CRC 期望值/实际值；
- 注入故障的固定原因字符串。

代码中没有把 Key/Value 放入 `Error()`。`CorruptError` 实现 `Unwrap() error
{ return ErrCorrupt }`，`VersionError` 同样包装 `ErrUnsupportedVersion`，调用
方应使用 `errors.Is`/`errors.As`。

## 11. 验证

- `go test -count=1 ./...`：全部通过；
- `go test -race ./...`：全部通过；
- `go vet ./...`：通过；
- 语句覆盖率约 86%，未覆盖部分主要是罕见 OS/FS 错误分支；
- 测试全部离线运行，`MemoryFS` 不访问网络或真实目录。

## 12. 当前范围

该实现聚焦题目要求的正确性和可测试性：

- SST 打开时载入全部条目，适合小规模到中等规模数据集和测试；
- 未实现块索引、布隆过滤器、压缩编码、后台定时压缩和多实例并发；
- 自动刷盘由 `MaxMemTableBytes` 阈值触发；压缩通过 `DB.Compact` 显式触发，
  也可由上层按策略调用；
- 文件格式已经包含魔数、版本和整体校验，后续可在不改变 WAL 固定格式的前提
  下演进 SST/清单版本。
