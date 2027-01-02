# 00 · 总体设计

> 口径截至 2027-01-02 `main`（v2.0.0）。README 的「特性 / 快速开始 / 写入与一致性 / 边界」是逐条细节的权威位置；磁盘格式细节与崩溃恢复时序见 [`01-storage-format.md`](01-storage-format.md)。

## 1. 这仓解决什么问题

自研 Java 17 嵌入式时序数据库，零运行时第三方依赖，面向进程内指标 / 监控 / 传感器等时间序列数据。

## 2. 分层与依赖方向

```
com.zifang.z.tsdb
├── Tsdb               对外入口：生命周期、读写路径、查询/聚合、删除/保留、统计、锁
├── TsdbOptions        打开选项（partitionMillis / sync / exclusiveLock / 自动 flush 阈值 / retention）
├── RawQuery / TsQuery 查询构建器（原始点 / 降采样聚合）
├── TagMatcher / FieldMatcher / Fill
├── TsResult / TsdbStats / RawPoint / WritePoint / MeasurementSchema / FieldType
├── TsMetrics          内置观测
├── TsStorage          （包内）持久化：manifest / WAL / 段文件 / 文件锁
└── SegmentCodec       列式段编解码（v2 编码，兼容读 v1）
```

依赖单向：`Tsdb → TsStorage → SegmentCodec`；数据模型与查询构建器不依赖存储。

## 3. 内存模型

- `measurements: Map<measurement, MeasurementData>`
  - `schema: MeasurementSchema`（字段类型首次写入登记，冲突报错）
  - `partitions: TreeMap<partitionStart, PartitionData>`，`partitionStart = floorDiv(ts, partitionMillis) * partitionMillis`
    - `memory: LinkedHashMap<(seriesKey, ts), RawPoint>` —— 内存点，天然按 `(序列, 时间戳)` 去重（last-write-wins）
    - `segments: List<SegRef>` —— 不可变段引用（path + 解码后的点列表 + min/max ts），每个分区正常情况 1 个段
    - `dirty: boolean` —— 删除/重写了段内容但尚未落盘
  - `tagIndex: tagKey -> tagValue -> Set<partitionStart>` —— 只用于等值匹配器的分区裁剪
- `SeriesKey`：按标签键排序拼接的规范化字符串，与标签插入顺序无关。

## 4. 写入路径

1. `write / writeBatch` 取写锁（`ReentrantReadWriteLock` 写锁，独占）。
2. 整批校验并归一化字段类型（批内 + 已有 schema 双重检查），任何错误整批失败。
3. `TsStorage.appendWal`：一帧 `[magic][len][crc32][payload]`，`sync=true` 时 fsync。
4. 写入内存分区（同 `(序列, ts)` 覆盖旧值，`points_deduped_total++`）并更新标签索引。
5. 超过 `maxMemoryPoints` 或 `maxWalBytes` 时自动 `flushInternal`（`auto_flushes_total++`）。

## 5. 查询路径

- 读锁可并发。先按等值 `TagMatcher` 查 `tagIndex` 裁剪候选分区；无等值匹配器则全扫。
- `collectPoints`：遍历候选分区的段（顺序扫描）与内存点，逐点做时间范围 + 标签匹配器 + 字段谓词 + 自定义谓词过滤；用 `LinkedHashMap<(seriesKey, ts), RawPoint>` 合并去重（内存晚于段，覆盖旧值），最后按时间戳排序。
- 原始查询 `RawQuery` 再做排序方向 / offset / limit；`count`、`latest` 有独立扫描路径（不排序）。
- 聚合 `TsQuery`：按 `groupBy` 标签分组（缺失标签记为 `""`），按 `interval`（可加 `timeOffset` 对齐偏移）分桶；每桶按 `Agg` 计算；`Fill` 非 `NONE` 时枚举 `[from, to)` 的全部桶并填充空桶；最后 `skip` / `limit`。
- 支持聚合：`AVG / SUM / MIN / MAX / COUNT / FIRST / LAST / RANGE / MEDIAN / STDDEV / QUANTILE / INCREASE / RATE / DERIVATIVE`。`INCREASE / RATE` 把「当前值 < 前值」视为计数器归零重置。

## 6. 持久化与提交协议（摘要）

`manifest.zts` 是唯一提交点，记录：`partitionMillis`、`retentionMillis`、`nextSegmentSeq`、`walOffset`、生效段清单（文件名/measurement/partitionStart/minTs/maxTs/点数）。

提交序列（`flush` / 删除 / 自动 flush 共用 `commit`）：

1. 为每个「有内存点或 dirty」的分区合并去重生成新段文件（临时文件 + 可选 fsync + 原子改名）。
2. 写 manifest（`walOffset = 提交前 WAL 大小`，清单只含新段），原子替换 —— **提交点**。
3. 删除旧段（第 2 步之后再删，崩溃只会留孤儿，打开时清理）。
4. 截断 WAL；若 WAL 非空再写一次 manifest（`walOffset = 0`）。

打开时：读 manifest → 按清单加载段（校验 measurement / partitionStart / 点数，缺失或损坏直接报错）→ 清理孤儿 `seg-*.zts` 与 `*.tmp`（不认识的非 `seg-*` `.zts` 视为污染报错）→ 若 WAL 大小 < `walOffset` 则复位为 0 → `loadWalFrom(walOffset)` 重放并截断损坏尾帧 → 重放点进入内存（同键覆盖）。无 manifest 的旧目录：扫描全部旧段（v1/v2）+ WAL 全量重放，然后补写 manifest。

## 7. 并发与锁

- `ReentrantReadWriteLock`：查询/统计持有读锁；写、删除、flush、自动 flush、`setRetention`、`close` 持有写锁；WAL 追加与段写入均在写锁内，天然单写者。
- 数据目录级独占文件锁 `LOCK`（`FileChannel.tryLock`），默认开启；`exclusiveLock(false)` 可关闭（仅供测试/特殊场景，同一目录多实例写入不在保证范围内）。

## 8. 已知边界

当前不包含：SQL 查询语言、HTTP / 远程协议、多节点集群 / 分片复制、复杂文本索引、持续后台 compaction 线程、跨分区段合并、段级二级标签索引；聚合与原始查询基于内存扫描（分区裁剪 + 段内顺序扫描），适合单机嵌入式场景。后续候选：段懒加载 + LRU、块级 min/max 时间索引、持久化降采样 rollup、查询 DSL。
