# 00 · 总体设计

> 口径截至 2027-01-02 `main`（v3.1.0）。README 的「特性 / 快速开始 / 边界」是逐条细节的权威位置；磁盘格式细节与崩溃恢复时序见 [`01-storage-format.md`](01-storage-format.md)。

## 1. 这仓解决什么问题

自研 Java 17 时序数据库，零运行时第三方依赖：既可嵌入式进程内使用，也可通过内置 HTTP 服务与轻量静态集群对外提供服务；覆盖指标/监控/日志/传感器等时间序列的写入、SQL 与聚合查询、全文检索、跨分区段合并、持久化降采样与保留清理。

## 2. 分层与依赖方向

```
com.zifang.z.tsdb
├── Tsdb                  对外入口：生命周期、读写、SQL/聚合/原始查询、删除/保留、compactRange、rollup、锁
├── TsdbOptions           打开选项（分区 / sync / 锁 / 自动 flush / retention / 后台维护 / 块缓存容量）
├── RawQuery / TsQuery    查询构建器（原始点 / 聚合；均支持标签、字段谓词与全文 match）
├── TagMatcher / FieldMatcher / FullTextMatcher / Fill
├── TextTokenizer         （包内）ASCII 整词 + CJK 单字/bigram 分词
├── SqlEngine / SqlResult （包内引擎 + 公开结果）SQL 子集解析与执行
├── Json                  零依赖 JSON 编解码（HTTP/集群/rollups 配置共用）
├── TsdbHttpServer        JDK 内置 HttpServer 的 HTTP API（查询/写入/SQL + 管理端点）
├── RollupRule            持久化降采样规则（rollups.json）
├── SnapshotInfo          一致性快照元数据（snapshot.json 的 SHA-256 清单）
├── TsResult / TsdbStats / RawPoint / WritePoint / MeasurementSchema / FieldType
├── TsMetrics             内置观测
├── TsStorage             （包内）持久化：manifest v2 / WAL / 段文件 / 文件锁
└── SegmentCodec          v3 列式块段编解码（兼容读 v1/v2），tryReadIndex/readBlock 支持懒加载

com.zifang.z.tsdb.cluster
├── ClusterConfig         静态成员 + replicationFactor + 超时
├── ClusterClient         java.net.http 节点间调用
└── ClusterNode           rendezvous 分片、同步复制、读副本回退、health/stopHttp
```

依赖单向：`Tsdb → TsStorage → SegmentCodec`；`SqlEngine → Tsdb`（复用裁剪与聚合）；`TsdbHttpServer → Tsdb`；`ClusterNode → Tsdb + TsdbHttpServer + ClusterClient`。

## 3. 内存模型

- `measurements: Map<measurement, MeasurementData>`
  - `schema: MeasurementSchema`（字段类型首次写入登记，冲突报错）
  - `partitions: TreeMap<partitionStart, PartitionData>`，`partitionStart = floorDiv(ts, partitionMillis) * partitionMillis`
    - `memory: LinkedHashMap<(seriesKey, ts), RawPoint>` —— 内存点，按 `(序列, 时间戳)` 去重（LWW）
    - `segments: List<SegRef>` —— 普通分区段引用
    - `dirty: boolean`
  - `spanningSegments: List<SegRef>` —— `compactRange` 产生的跨分区段（不挂分区）
  - `tagIndex: tagKey -> tagValue -> Set<partitionStart>` —— 等值匹配器的分区裁剪；`spanningTagValues` 记录跨分区段标签值供 `tagKeys/tagValues`
- `SegRef`：`path / seq / spanning / partitionStart / SegmentCodec.Index index / List<RawPoint> eager / minTs / maxTs / pointCount`。v3 段打开时只读索引（`index != null`，懒加载）；旧 v1/v2 段或旧目录段一次性完整解码（`eager != null`）。
- `BlockCache`：`(path, blockIndex) -> List<RawPoint>` 的同步 LRU（`LinkedHashMap` access-order），容量 `blockCacheBlocks`（默认 256，0 关闭）。
- **LWW 定序**：跨段按 `seq` 升序扫描（旧→新），内存点最后覆盖；同一 `(seriesKey, timestamp)` 在结果 Map 中只保留最新值。

## 4. 写入路径

1. `write / writeBatch` 取写锁。
2. 整批校验并归一化字段类型（批内 + 已有 schema 双重检查），任何错误整批失败。
3. `TsStorage.appendWal`：一帧 `[magic][len][crc32][payload]`，`sync=true` 时 fsync。
4. 写入内存分区（同 `(序列, ts)` 覆盖旧值，`points_deduped_total++`）并更新标签索引。
5. 超过 `maxMemoryPoints` 或 `maxWalBytes` 时自动 `flushInternal`（`auto_flushes_total++`）。
6. 后台维护线程（配置 `backgroundCompactionMillis > 0`）周期执行：retention 清理 + 内存/脏分区 flush；若同时开启 `backgroundRollup(true)`，每轮对全部 rollup 规则调用 `runRollupInternal(now)` 并持久化 watermark。

## 5. 查询路径（索引裁剪与懒加载）

1. 等值 `TagMatcher` 先查 `tagIndex` 得到候选分区集合（无等值匹配器则全扫；候选为空短路返回）。
2. 对每个段（普通分区段 + 跨分区段混合，按 `seq` 升序）：
   - **段级裁剪**：段 `[minTs, maxTs]` 与查询范围不相交跳过；`TagMatcher.mayMatchDictionary(段标签字典)` 可安全排除整段（EQ/IN/REGEX/EXISTS 依据缺失直接排除；NEQ/NOT_REGEX/NOT_EXISTS 保守返回可匹配）；`FullTextMatcher` 词元必须全部出现在段级 `textDictionary[field]`，否则整段排除（`segments_pruned_total++`）。
   - **块级裁剪（v3 懒加载）**：按块 `[minTs, maxTs]` 与查询范围跳过无关块；全文匹配再按块 `textTokens[field]` 跳过不含全部词元的块（`segment_blocks_skipped_total++`）；命中块经 LRU 缓存或 `SegmentCodec.readBlock` 读取并校验块 CRC（`segment_blocks_loaded_total++`）；只对块内时间范围过滤后的点执行谓词。
3. 内存分区按候选分区与时间范围遍历内存点。
4. 用 `LinkedHashMap<(seriesKey, ts), RawPoint>` 合并去重（段旧→新，内存最后），排序后按查询参数裁剪。
5. `count` / `latest` 有独立扫描路径（不排序）；`stats()` 只用段索引/内存元数据，不加载数据块；`series()` 需要还原标签组合，会读取块。

### SQL 与聚合

- `querySql(sql)` 在读锁内由 `SqlEngine` 解析：SELECT 列表 / WHERE / GROUP BY `time(interval)` + 标签 / HAVING / ORDER BY（可多列）/ LIMIT/OFFSET。
- WHERE 顶层 AND 条件中：`time` 比较下推为 `[from, to)`；标签等值/不等/正则/IN 下推为 `TagMatcher`；`MATCH` 下推为 `FullTextMatcher`；剩余条件作为谓词在所有候选点上求值（保证语义等价）。
- 聚合复用 `TsQuery.Agg` 的聚合实现；`GROUP BY time(interval)` 按 `floorDiv(ts, interval) * interval` 分桶；`count(*)` 计所有点，`count(f)` 计字段存在点，其余聚合仅数值字段。
- `HAVING` 在分组求值后、`ORDER BY`/`LIMIT`/`OFFSET` 之前过滤：左值可引用 SELECT 列别名（分组标签/时间/聚合别名）或与 SELECT 中相同的聚合函数，右侧为常量/时间值，支持比较、正则、`AND/OR/NOT` 与括号；非聚合查询带 `HAVING` 直接报错。
- `TsQuery` 聚合支持 `groupBy` 标签、`timeOffset`、`Fill`（NONE/ZERO/PREVIOUS/LINEAR/NULL）、`skip`/`limit`；`INCREASE/RATE` 将「当前值 < 前值」视为计数器归零。

## 6. 跨分区段合并与删除

- `compactRange(measurement, from, to)`（写锁）：先把所有内存点落盘到各自分区段（不单独提交）；收集与 `[from, to)` 相交的普通分区段与跨分区段，候选 >= 2 时把所有候选段的全部点按 `seq` 合并（内存最新）、去重排序，写成一个 `spanning=true` 的新 v3 段（`partitionStart = minTs 所在分区`），旧候选段移出模型进入 obsolete，单次 `commit` 完成替换；返回新段点数。
- 存在跨分区段的 measurement 执行删除（`deleteRange/deleteBefore/deleteSeries/deleteMeasurement/applyRetention`）：先按 `seq` 合并全 measurement 所有段与内存点（内存最新）并去重，若命中删除则整测量重写为一个新跨分区段（或清空）并清理全部旧段——避免新段 `seq` 更大而让被覆盖的旧值复活；未命中删除时仅把内存点按分区正常 flush。
- 无跨分区段时删除按分区合并旧段 + 内存 → 过滤 → 重写（只有确实删除或存在未落盘内存点的分区才重写），保证 WAL 截断安全。

## 7. 持久化与提交协议（摘要）

`manifest.zts` 是唯一提交点（v2）：`partitionMillis`、`retentionMillis`、`nextSegmentSeq`、`walOffset`、段清单（fileName/measurement/partitionStart/minTs/maxTs/pointCount/seq/spanning）。v1 manifest 兼容读取，下次提交写 v2。

提交序列（`flush` / 删除 / `compactRange` / 自动 flush / 后台 flush 共用 `commit`）：

1. 写新段文件（临时文件 + 可选 fsync + 原子改名）。
2. 写 manifest（`walOffset = 提交前 WAL 大小`）—— 提交点。
3. 删除旧段（提交后删除，崩溃只留孤儿，打开时清理）。
4. 截断 WAL；若有 WAL 字节再写一次 manifest（`walOffset = 0`）。

打开时：读 manifest → 按清单加载段（v3 只读索引；校验 measurement/partitionStart/pointCount 与索引/旧解码结果一致；缺失或损坏直接报错）→ 清理孤儿段/临时文件 → `walSize < walOffset` 复位 → 重放 WAL 并截断损坏尾帧 → 重放点进入内存（同键覆盖）。无 manifest 的旧目录：扫描全部旧段（v1/v2 eager）+ 全量重放 WAL，补写 v2 manifest。`rollups.json` 独立原子替换持久化规则与 watermark（不参与 manifest 提交点）。

## 8. 后台维护、HTTP 与集群

- **后台维护**：`ScheduledExecutorService` 单 daemon 线程，周期执行 retention 清理（若 `retentionMillis > 0`）+ 脏内存分区 flush；开启 `backgroundRollup(true)` 时自动推进全部 rollup 规则并持久化 watermark；写锁内执行，`closed` 检查；记录 `background_compactions_total` 与耗时。
- **HTTP**：每请求独立线程池；写/查/聚合/SQL 与管理端点（`/api/v1/series`、`/tags`、`/rollups`、`/rollup`、`/delete`、`/compact`、`/snapshot`）全部复用 `Tsdb` 公开 API；错误映射：`ZTsdbException`/`IllegalArgumentException` → 400，其余 500；未知路径 404，方法不符 405。
- **前端观测（v3.2.0）**：`GET /dashboard` 返回内置单页 HTML（classpath 资源 `/com/zifang/z/tsdb/dashboard.html`，启动服务器时一次性载入内存，零外部 CDN/依赖）；`GET /api/v1/overview` 聚合 `stats()` + `metricsSnapshot()` + `slowOpRows()` + `statsByMeasurement()` + schema + rollup 规则，供前端一次轮询。前端为原生 JS + Canvas 折线图（含悬停提示），四个视图：总览（KPI/吞吐、延迟、块缓存趋势/measurement 表/慢操作）、数据浏览（`/api/v1/query` 聚合趋势 + `/api/v1/query_raw` 原始点）、SQL 控制台（`/api/v1/sql`）、元数据与运维（`/api/v1/tags`、`/series`、`/rollup`、`/snapshot`、`/compact`）；吞吐/块缓存速率由前端对相邻两次 `/api/v1/overview` 的累计计数器求差计算，最多保留 60 个采样点；默认 5 秒刷新（2s/10s/暂停可选）。
- **集群**：`owners(measurement)` 用 `SHA-256(measurement + "\0" + memberUrl)` 前 8 字节打分降序取前 `replicationFactor` 个成员（纯函数，节点间无需协调）；写与管理操作（`deleteRange`/`deleteSeries`/`deleteMeasurement`/`compactRange`）同步发往所有 owner，任一失败收集后抛错；读按 owner 顺序尝试，失败自动回退下一副本；`isSelf` 时直接访问本地 `Tsdb`（管理操作本地直调、远端走对应 HTTP 端点）。
- **快照**：`snapshot(targetDir)` 写锁内先 `flushInternal`，复制 manifest、清单内段与 rollups.json 到空目录并计算每个文件 SHA-256 写入 `snapshot.json`（`SnapshotInfo`）；`verifySnapshot(dir)` 逐文件核对大小与哈希并校验 manifest 哈希；快照目录可直接作为数据目录打开，不含 WAL/LOCK。

## 9. 并发与锁

- `ReentrantReadWriteLock`：查询/统计/SQL 持有读锁；写、删除、flush、compactRange、rollup 执行、setRetention、后台维护、close 持有写锁（写锁可重入，`rollup`/自动 flush/内部提交均在已持锁上下文调用内部方法）。
- 块缓存使用独立 `synchronized` LRU；数据目录独占文件锁 `LOCK`（`FileChannel.tryLock`，默认开启）。

## 10. 已知边界

- 集群不做共识/选主/自动故障转移与自动重新分片；写要求全部副本成功（可能部分写入）；成员变更需人工同步配置；集群读覆盖原始点/全文检索，跨分片聚合/SQL 未做 scatter-gather。
- HTTP 无鉴权/TLS/限流；SQL 为子集（无 JOIN/子查询/多 measurement；`HAVING` 只能引用已选列别名或已选聚合，无聚合间算术表达式）；全文分词为 ASCII 整词 + CJK 单字/bigram，AND 语义无排序打分。
- 快照为写锁 + flush 的进程内一致性复制（阻塞写入，非增量/硬链接），内存库不支持；快照目录被打开写入后 `snapshot.json` 不再对应当前内容。
- rollup 由调用方通过 `runRollup(s)` 触发，或显式开启 `backgroundRollup(true)` 后由后台维护线程自动推进（默认关闭）；迟到数据推进 watermark 后不回算。
- 段级标签索引是段内值字典（整段排除），不是逐标签倒排求交。
