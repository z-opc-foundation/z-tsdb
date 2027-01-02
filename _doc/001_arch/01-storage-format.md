# 01 · 磁盘格式规范

> 对应 v2.0.0。所有多字节整数为大端（`DataOutputStream` 默认），字符串为 `int 字节长 + UTF-8`（`-1` 表示 null）。

## 1. 目录布局

```
<dir>/
  LOCK              独占文件锁（空文件，进程存活期间持有）
  manifest.zts      提交点（CRC32 尾）
  manifest.zts.tmp  写 manifest 时的临时文件，原子改名
  wal.log           WAL 帧（提交后截断为 0 字节）
  segments/
    seg-<base36 时间>-<seq>.zts   列式段（CRC32 尾）
    *.tmp                         段写入临时文件
```

## 2. manifest.zts

```
int    magic = 0x5A54534D ("ZTSM")
int    version = 1
long   partitionMillis
long   retentionMillis          (-1 表示未设置)
long   nextSegmentSeq           下一段序号（单调递增）
long   walOffset                wal.log 前 walOffset 字节已被清单内段覆盖，重放从该偏移开始
int    segmentCount
repeat segmentCount:
  string fileName               segments/ 下的文件名
  string measurement
  long   partitionStart
  long   minTs
  long   maxTs
  long   pointCount
int    crc32                    覆盖以上全部字节
```

写入方式：写 `manifest.zts.tmp`（可选 fsync）→ `ATOMIC_MOVE` 覆盖 `manifest.zts`。读到 CRC 错误 / 魔数错误 / 版本不符直接抛 `ZTsdbException`。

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

## 4. 列式段 seg-*.zts

### 4.1 头部与尾部

```
int    magic = 0x5A545353 ("ZTSS")
int    version               2=当前编码；1=旧版（仍可读）
string measurement
long   partitionStart
int    pointCount
--- 仅 version >= 2 ---
long   minTimestamp
long   maxTimestamp
--- 列数据 ---
timestamps → tags → fields
int    crc32                 覆盖前面全部字节
```

### 4.2 时间戳列

按时间戳升序排列后做 delta-of-delta，zigzag varint：

- `ts[0]` 直接 zigzag varint；
- `ts[1] - ts[0]` 为第一段 delta（zigzag varint）；
- `ts[i] - ts[i-1] - prevDelta` 为 dod（zigzag varint）。

### 4.3 标签列

```
int     tagKeyCount
repeat:
  string key
  int    dictSize
  repeat dictSize: string value
  pointCount × unsigned varint  0=该点无此标签，否则为 dictIndex + 1
```

标签键按字典序写出；每点重建标签 Map（`LinkedHashMap`）。

### 4.4 字段列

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
| DOUBLE (v2) | **Gorilla 位流**：`int byteLen` + `byte[]`（MSB-first 位打包，见 4.5） |
| DOUBLE (v1) | 每个值与前值做按位异或，unsigned varint（`prevBits` 初值 0） |
| LONG | 差值的 zigzag varint（`prev` 初值 0） |
| STRING | `int dictSize` + 字典字符串 + 每个现值 unsigned varint 下标 |
| BOOLEAN | `byte[(presentCount + 7) / 8]` 位打包（按 present 顺序） |

### 4.5 Gorilla DOUBLE 位流

对 present 序列 `d0, d1, ...`：

1. `d0` 写 64 位原样（`Double.doubleToLongBits`）。
2. 对 `di`（i≥1），`xor = bits(di) ^ bits(di-1)`：
   - `xor == 0`：写 1 位 `0`。
   - `xor != 0`：写 1 位 `1`；
     - 若当前窗口存在且 `leadingZeros(xor) >= prevLeading && trailingZeros(xor) >= prevTrailing`：写 1 位 `0`（复用窗口），再写 `len = 64 - prevLeading - prevTrailing` 位有效位 `bits >>> prevTrailing`；
     - 否则：写 1 位 `1`，写 5 位 `cappedLeading = min(leadingZeros(xor), 31)`，写 6 位 `len - 1`（`len = 64 - cappedLeading - trailing`），写 `len` 位有效位 `bits >>> trailing`；更新窗口为 `(cappedLeading, trailing)`。

解码：读 `control`，`0` → 与上一个值相同；`1` 再读 `second`，`0` → 复用窗口（`len = 64 - prevLeading - prevTrailing`），`1` → 读 `leading(5) / len-1(6)` 得窗口 `trailing = 64 - leading - len`；把有效位合并进上一个值的对应位段即得当前 bits。最后不足 8 位的尾字节补 0。

## 5. 提交协议与崩溃窗口

提交（`flush` / 删除 / 自动 flush）：

```
A. 为每个 dirty 或有内存点的分区：合并旧段 + 内存 → 去重(last-write-wins) → 排序 → 写新段文件（.tmp → 原子改名）
B. 写 manifest M1：生效段清单 = 当前内存模型里的段，walOffset = 提交前 wal.log 大小 N
C. 删除旧段文件（A 中被替换的段）
D. wal.log 截断为 0
E. 若 N > 0：写 manifest M2（walOffset = 0）
```

| 崩溃点 | 磁盘状态 | 恢复结果 |
|---|---|---|
| A 中（新段已写、manifest 未换） | 旧 manifest + 完整旧段 + 完整 WAL + 新段孤儿 | 按旧 manifest 加载旧段，重放全部 WAL → 数据完整；孤儿新段被清理 |
| A 后 B 前（manifest 仍是旧提交） | 同上 | 同上（旧段未删除） |
| B 后 C 前（M1 已提交） | 新段已列清单，旧段遗留为孤儿，WAL 仍是 N 字节 | 新段已含全部点；`walOffset=N` 跳过 WAL 已覆盖字节，不重复；旧段清理 |
| C 后 D 前 | M1 + 新段，WAL 仍是 N 字节 | 同上一行（`walOffset=N` 跳过全部旧帧） |
| D 后 E 前 | M1（`walOffset=N`）但 wal.log 0 字节 | 打开时发现 `walSize(0) < walOffset(N)` → 偏移复位 0 并回写 manifest；新写入从 0 追加，不丢 |
| E 后 | M2（`walOffset=0`）+ 空 WAL + 新段 | 正常 |

删除路径共用该协议：删除后受影响分区被标 `dirty`（或整段清空）并进入 A，manifest 提交时旧段被移出清单，WAL 被 `walOffset` 跳过/截断，因此已删除数据不会从 WAL 复活。

## 6. 旧版目录迁移（1.0.0 → 2.0.0）

- 1.0.0 目录无 `manifest.zts`，`segments/seg-*.zts` 为 v1 格式，`wal.log` 从偏移 0 重放。
- 2.0.0 首次 `open`：未读到 manifest → 扫描 `segments/` 全部 `.zts`（v1/v2 均可解码）→ `loadWalFrom(0)` 全量重放 → 以当前内存模型生成并写出 manifest（`walOffset=0`、`nextSegmentSeq` 取旧段文件名最大序号 + 1）。
- 之后首次 `flush` 会把旧段合并重写为 v2 段并删除旧段。
