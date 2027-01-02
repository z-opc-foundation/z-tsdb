# 01 · 磁盘格式规范

> 对应 v3.1.0。所有多字节整数为大端（`DataOutputStream` 默认），字符串为 `int 字节长 + UTF-8`（`-1` 表示 null）。

## 1. 目录布局

```
<dir>/
  LOCK              独占文件锁（空文件，进程存活期间持有）
  manifest.zts      提交点（v2，CRC32 尾）
  manifest.zts.tmp  写 manifest 时的临时文件，原子改名
  rollups.json      持久化降采样规则 + watermark（临时文件 + 原子改名）
  rollups.json.tmp
  wal.log           WAL 帧（提交后截断为 0 字节）
  segments/
    seg-<base36 时间>-<seq>.zts   列式块段（v3 当前编码，兼容读 v1/v2）
    *.tmp                         段写入临时文件
```

## 2. manifest.zts

```
int    magic = 0x5A54534D ("ZTSM")
int    version = 2
long   partitionMillis
long   retentionMillis          (-1 表示未设置)
long   nextSegmentSeq           下一段序号（单调递增；v3 跨分区段也消耗序号）
long   walOffset                wal.log 前 walOffset 字节已被清单内段覆盖，重放从该偏移开始
int    segmentCount
repeat segmentCount:
  string  fileName              segments/ 下的文件名
  string  measurement
  long    partitionStart        跨分区段为 minTs 所在分区起点
  long    minTs
  long    maxTs
  long    pointCount
  long    seq                   v2 新增：段写入序号，跨段 LWW 定序依据
  boolean spanning              v2 新增：true 表示跨分区段（不挂常规分区）
int    crc32                    覆盖以上全部字节
```

兼容：读取 `version = 1`（无 `seq`/`spanning` 字段）时，`seq` 从文件名 `seg-<time>-<seq>.zts` 解析，`spanning = false`；下次 `commit` 写出 v2。版本非 1/2、CRC 错误、魔数错误直接抛 `ZTsdbException`。

写入方式：写 `manifest.zts.tmp`（可选 fsync）→ `ATOMIC_MOVE` 覆盖 `manifest.zts`。

## 3. wal.log

帧格式（一帧包含一批写入的多个 entry）：

```
int    magic = 0x5A545357 ("ZTSW")
int    len           payload 字节长度
int    crc32         payload 的 CRC32
byte[] payload
  int  entryCount
  repeat:
    string measurement
    long   timestamp
    int    tagCount
    repeat: string tagKey, string tagValue
    int    fieldCount
    repeat: string fieldName, byte typeOrdinal(0=DOUBLE,1=LONG,2=STRING,3=BOOLEAN), value
```

- 重放从 `walOffset` 开始（`walOffset > 文件大小` 时按 0 处理并立刻把 manifest 复位为 0）。
- 逐帧校验 magic / 长度 / CRC；遇到第一帧非法即停止，并把文件截断到最后一个合法帧末尾（半截写崩溃）。
- entry 重放进内存分区时按 `(seriesKey, timestamp)` 去重（同键后者覆盖）。
- rollup 产出同样追加 WAL 帧后再进入内存。

## 4. 列式段 seg-*.zts

### 4.1 文件布局（v3）

```
int    magic = 0x5A545353 ("ZTSS")
int    version = 3
string measurement
long   partitionStart
int    pointCount
long   minTimestamp
long   maxTimestamp
int    blockCount
--- 数据块区（顺序存放 blockCount 个块，每块最多 256 点，按时间戳升序切块） ---
block[0]  block[1] ...
--- 索引区 ---
int    blockCount
repeat blockCount:
  long   minTs
  long   maxTs
  int    pointCount
  long   offset                块在文件中的起始偏移
  int    length                块字节长度
  int    crc32                 块字节的 CRC32
  int    textFieldCount
  repeat:
    string field
    int    tokenCount
    repeat tokenCount: string token     块内该字符串字段出现的全部全文 token（排序去重）
int    tagKeyCount
repeat:
  string key
  int    valueCount
  repeat valueCount: string value       段级标签值字典
int    fieldCount
repeat:
  string field
  byte   typeOrdinal
int    seriesCount
repeat seriesCount: string seriesKey    段内去重序列键（供 stats 免加载统计）
--- 尾部 16 字节 ---
long   indexOffset
int    indexLength
int    indexCrc32              索引区 CRC32
```

索引区中的 `minTs/maxTs` 为块首/末点时间戳；块内 `textTokens` 覆盖块内该字段全部 STRING 值的分词 token；`tagDictionary`、`fieldTypes` 为段级汇总。

### 4.2 数据块内部布局

每个块独立使用 v1/v2 的列式编码（块内点数 ≤ 256，按块内升序点重建）：

```
timestamps → tags → fields
```

#### 时间戳列

按时间戳升序排列后做 delta-of-delta，zigzag varint：

- `ts[0]` 直接 zigzag varint；
- `ts[1] - ts[0]` 为第一段 delta（zigzag varint）；
- `ts[i] - ts[i-1] - prevDelta` 为 dod（zigzag varint）。

#### 标签列

```
int     tagKeyCount
repeat:
  string key
  int    dictSize
  repeat dictSize: string value
  pointCount × unsigned varint  0=该点无此标签，否则为 dictIndex + 1
```

标签键按字典序写出；每点重建标签 Map（`LinkedHashMap`）。

#### 字段列

```
int     fieldCount
repeat:
  string fieldName
  byte   typeOrdinal
  int    presentCount
  byte[(pointCount + 7) / 8] presence 位图（第 i 位=1 表示第 i 个点有该字段）
  按类型编码 presentCount 个非空值：
```

| 类型 | 编码 |
|---|---|
| DOUBLE | **Gorilla 位流**：`int byteLen` + `byte[]`（MSB-first 位打包，见 4.3） |
| LONG | 差值的 zigzag varint（`prev` 初值 0） |
| STRING | `int dictSize` + 字典字符串 + 每个现值 unsigned varint 下标 |
| BOOLEAN | `byte[(presentCount + 7) / 8]` 位打包（按 present 顺序） |

### 4.3 Gorilla DOUBLE 位流

对 present 序列 `d0, d1, ...`：

1. `d0` 写 64 位原样（`Double.doubleToLongBits`）。
2. 对 `di`（i≥1），`xor = bits(di) ^ bits(di-1)`：
   - `xor == 0`：写 1 位 `0`。
   - `xor != 0`：写 1 位 `1`；
     - 若当前窗口存在且 `leadingZeros(xor) >= prevLeading && trailingZeros(xor) >= prevTrailing`：写 1 位 `0`（复用窗口），再写 `len = 64 - prevLeading - prevTrailing` 位有效位 `bits >>> prevTrailing`；
     - 否则：写 1 位 `1`，写 5 位 `cappedLeading = min(leadingZeros(xor), 31)`，写 6 位 `len - 1`（`len = 64 - cappedLeading - trailing`），写 `len` 位有效位 `bits >>> trailing`；更新窗口为 `(cappedLeading, trailing)`。

解码：读 `control`，`0` → 与上一个值相同；`1` 再读 `second`，`0` → 复用窗口（`len = 64 - prevLeading - prevTrailing`），`1` → 读 `leading(5) / len-1(6)` 得窗口 `trailing = 64 - leading - len`；把有效位合并进上一个值的对应位段即得当前 bits。最后不足 8 位的尾字节补 0。

### 4.4 兼容读取 v1 / v2 段

- v1：`ZTSS` + version=1 + measurement + partitionStart + pointCount + 旧列式数据（时间戳 + 标签 + 字段；DOUBLE 为异或 varint）+ 整文件 CRC32。
- v2：v1 头增加 `minTimestamp`/`maxTimestamp`（位于 pointCount 之后），DOUBLE 改为 Gorilla 位流，整文件 CRC32 尾。
- 打开时 `SegmentCodec.tryReadIndex` 只读头部与尾部 16 字节尾部指针：版本 != 3 返回 `null`，由调用方整文件解码为 eager 段（旧目录/旧段兼容）；v3 只读取并校验索引区（索引 CRC、头/索引一致性），不加载数据块。
- 块读取：按 `BlockMeta.offset/length` 定位读取并校验块 CRC32，解码列数据为 `List<RawPoint>`（经块 LRU 缓存）。

## 5. 提交协议与崩溃窗口

提交（`flush` / 删除 / `compactRange` / 自动 flush / 后台 flush）：

```
A. 为每个需要重写的分区（或跨分区合并/删除时的整 measurement）生成新段文件（.tmp → 原子改名）
B. 写 manifest M1（v2）：生效段清单 = 当前内存模型里的段（含 seq/spanning），walOffset = 提交前 wal.log 大小 N
C. 删除旧段文件（A 中被替换/合并的段）
D. wal.log 截断为 0
E. 若 N > 0：写 manifest M2（walOffset = 0）
```

| 崩溃点 | 磁盘状态 | 恢复结果 |
|---|---|---|
| A 中（新段已写、manifest 未换） | 旧 manifest + 完整旧段 + 完整 WAL + 新段孤儿 | 按旧 manifest 加载旧段，重放全部 WAL → 数据完整；孤儿新段被清理 |
| A 后 B 前 | 同上 | 同上（旧段未删除） |
| B 后 C 前（M1 已提交） | 新段已列清单，旧段遗留为孤儿，WAL 仍是 N 字节 | 新段已含全部点；`walOffset=N` 跳过 WAL 已覆盖字节；旧段清理 |
| C 后 D 前 | M1 + 新段，WAL 仍是 N 字节 | 同上 |
| D 后 E 前 | M1（`walOffset=N`）但 wal.log 0 字节 | 打开时发现 `walSize(0) < walOffset(N)` → 偏移复位 0 并回写 manifest |
| E 后 | M2（`walOffset=0`）+ 空 WAL + 新段 | 正常 |

删除/合并路径共用该协议：被删/被合并段移出清单进入 obsolete，manifest 提交后删除旧段并截断/跳过 WAL，因此已删除数据不会从 WAL 复活；跨分区段与普通分区段的 LWW 由 `seq` 定序（新段序号总是更大，因此删除后整测量重写避免旧值复活）。

## 6. rollups.json

```json
{"version":1,"rules":[{"id":"latency_1m","source":"cpu","target":"cpu_rollup_60000ms","field":"value",
  "agg":"AVG","interval":60000,"quantile":0.5,"watermark":1700000280000}]}
```

- 规则字段：`id/source/target/field/agg/interval/quantile/watermark`；写入走 `.tmp` + fsync + 原子替换。
- `runRollup(id, uptoMillis)`：仅处理 `[watermark, floor(uptoMillis/interval)*interval)` 的完整桶，写入目标 measurement 同标签序列（时间戳=桶起点，值=聚合结果；`COUNT` 写 LONG，其余写 DOUBLE），随后先写 WAL 再更新内存并持久化新 watermark；重复运行不重复产出。

## 7. 快照目录格式（snapshot.json）

`Tsdb.snapshot(targetDir)` 在写锁内 flush 后生成独立数据目录：

```
<snapDir>/
  manifest.zts            数据目录 manifest 的副本（v2）
  segments/seg-*.zts      当前生效段文件副本（只复制 manifest 清单内段）
  rollups.json            存在时复制
  snapshot.json           快照元数据与 SHA-256 清单
```

`snapshot.json`：

```json
{"version":1,"created_at":1766000000000,"segment_count":2,"total_bytes":1234,
 "manifest_sha256":"<64 hex>",
 "files":[{"path":"manifest.zts","size":123,"sha256":"..."},
          {"path":"segments/seg-...-1.zts","size":...},
          {"path":"rollups.json","size":...,"sha256":"..."}]}
```

- `files` 含 `manifest.zts` 及所有复制文件；`total_bytes` 为各文件大小之和；`manifest_sha256` 与清单中 `manifest.zts` 的哈希一致。
- `Tsdb.verifySnapshot(snapDir)` 校验版本、逐文件大小与 SHA-256（拒绝绝对路径/含 `\`/越界路径）、manifest 哈希一致性；`SnapshotInfo` 为对应元数据对象。
- 快照目录不含 `wal.log` 与 `LOCK`，可直接 `Tsdb.open(snapDir)`（首次打开会创建空 `wal.log`；若发生提交会改写其 manifest 与 snapshot.json 不再对应）。
- 快照不是崩溃恢复协议的一部分：manifest 提交点在 `manifest.zts`，快照文件复制期间持有写锁并先完成 flush，因此复制的是提交后的稳定状态。

## 8. 旧版目录迁移（2.0.0 → 3.1.0）

- 2.0.0 的 v1/v2 段、v1 manifest 均可直接打开：v1/v2 段整段解码为 eager 段参与查询；v1 manifest 解析时补 `seq`（取自文件名）与 `spanning=false`。
- 首次被重写（flush / 删除合并 / compactRange）的分区段升级为 v3；manifest 在下次提交时写为 v2。
- 3.1.0 为当前 release 版本（磁盘格式与 3.0.0 相同，仅新增快照与管理能力）；1.0.0 目录仍按无 manifest 旧目录路径迁移（扫描旧段 + 全量重放 WAL + 补写 manifest）。
