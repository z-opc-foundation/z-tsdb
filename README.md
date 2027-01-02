# z-tsdb

自研 Java 17 嵌入式/轻量服务化时序数据库，零运行时第三方依赖，面向进程内指标、监控、日志、传感器等时间序列数据。

## 特性

- **数据模型**：measurement + 毫秒时间戳 + 字符串标签（tags）+ 强类型字段（DOUBLE / LONG / STRING / BOOLEAN，字段类型首次写入自动登记，冲突报错）。
- **去重语义（last-write-wins）**：同一 measurement 下 `(标签集合, 时间戳)` 唯一标识一个点，后写入覆盖先写入；内存、批内、flush、WAL 重放、跨分区段合并、重开后查询都按同一语义去重（`points_deduped_total` 计数）。
- **时间分区与分片内标签索引**：默认按小时分区（可配 `partitionMillis`，持久化在 manifest 中），按 `tagKey=value -> 分区集合` 维护内存标签倒排索引；等值匹配器先裁剪分区，段级标签字典（`SegmentCodec.Index.tagDictionary`）再在段粒度安全排除整段（`!=`/`!~`/`notExists` 保守不裁剪）。
- **列式块段（格式 v3，兼容读 v1/v2）**：
  - 段文件 = 头部 + 每 256 点一个独立列式编码块 + 段级索引 + 16 字节尾部（索引偏移/长度/CRC）。
  - 编码沿用 v1/v2：时间戳 delta-of-delta zigzag varint、标签字典 + varint 索引、字段 presence 位图、DOUBLE Gorilla 位流、LONG 差值 varint、STRING 字典、BOOLEAN 位图；每块独立 CRC32。
  - **段懒加载 + 块级 min/max 时间索引**：打开只读段索引，不加载数据块；查询先按段级时间范围/标签字典/全文 token 字典裁剪整段，再按块 min/max 时间与块内 token 集合跳过无关块，只加载命中的块（LRU 缓存，容量 `blockCacheBlocks`，默认 256 块，0 关闭）。
  - **段级全文倒排**：字符串字段分词（ASCII 整词小写；CJK 单字 + 相邻 bigram）写入块级 `textTokens` 与段级 `textDictionary`；`FullTextMatcher` 采用 AND 词元语义，支持 `RawQuery.match` / `TsQuery.match` / `Tsdb.search` / SQL `MATCH(field,'词')`。
- **崩溃一致持久化（manifest v2 + WAL + 段）**：
  - `manifest.zts` 是唯一提交点：记录 `partitionMillis`、`retentionMillis`、`nextSegmentSeq`、`walOffset` 与生效段清单（文件名/measurement/partitionStart/minTs/maxTs/点数/**seq/spanning**），CRC32 保护、临时文件 + 原子改名；兼容读取 v1 manifest（旧 6 字段自动迁移，下次提交写 v2）。
  - `wal.log` 帧格式 `[magic][len][crc32][payload]`，每批写入先写 WAL 再更新内存；打开时从 `walOffset` 重放并截断半截/损坏尾帧。
  - 提交顺序：写新段 → manifest(`walOffset=N`) → 删旧段 → 截断 WAL → manifest(`walOffset=0`)；打开时清理孤儿段/临时文件，清单内段缺失或损坏直接报错；数据目录独占文件锁 `LOCK`（默认开启）。
- **跨分区段合并（spanning segment）**：`compactRange(measurement, from, to)` 把与范围相交的普通分区段与已有跨分区段合并为一个 `spanning=true` 的新段（段清单记录 `spanning`，加载时挂到 measurement 级 `spanningSegments`，不参与按分区标签索引，只用段级字典裁剪）；与普通分区段共存时按段 `seq` 从旧到新 + 内存最新做 LWW 合并；对存在跨分区段的 measurement 做删除会按全测量合并去重后重写，保证旧值不会因新段序号更大而复活。
- **后台维护线程**：`TsdbOptions.backgroundCompactionMillis(>0)` 开启单线程 daemon 定时任务：按 `retentionMillis` 清理过期点并把内存点落盘（`background_compactions_total` / `background_compaction_time_ms`）；开启 `backgroundRollup(true)` 时每轮自动推进所有 rollup 规则并持久化 watermark；`close()` 自动停止。
- **SQL 查询子集**：`db.querySql(sql)` / `SqlResult`（列 + 行）：
  - `SELECT * | 列 [AS 别名] | 聚合(...) [AS 别名] FROM measurement`
  - `WHERE` 支持 `AND/OR/NOT`、`= != <> < <= > >=`、`=~`/`!~`（全串正则）、`IN`、`BETWEEN`、`IS [NOT] NULL`、`MATCH(field,'查询')`，值为数字、字符串、时间字面量（ISO-8601 / `yyyy-MM-dd`）与 `now() - 5m`。
  - `GROUP BY time(1m)[, tag...] | tag...`、`HAVING 聚合条件`（支持聚合别名或已选聚合函数、比较运算/正则、`AND/OR/NOT` 与括号，在 `ORDER BY`/`LIMIT` 之前过滤分组）、`ORDER BY 列 [ASC|DESC][, ...]`（多列排序）、`LIMIT n [OFFSET m]`。
  - 聚合函数：`count(*)` / `count(f)` / `sum` / `avg` / `min` / `max` / `first` / `last` / `range` / `stddev` / `median` / `quantile(f, q)` / `increase` / `rate` / `derivative`；聚合查询允许选择 GROUP BY 中的标签列；时间桶聚合自动在结果首列输出 `time`。
  - WHERE 中顶层的 `time` 比较、标签等值/IN/正则与 `MATCH` 会被下推为时间范围、`TagMatcher`、`FullTextMatcher` 以复用分区/段/块裁剪，再对点执行完整谓词。
- **HTTP 服务**：`TsdbHttpServer`（JDK 内置 `com.sun.net.httpserver`，零依赖，默认绑定 `127.0.0.1`，支持端口 0 随机端口）：
  - `GET /dashboard`（内置可观测性前端控制台单页 HTML，零外部 CDN/依赖）、`GET /api/v1/overview`（控制台总览：统计 + 指标 + 慢操作 + measurement 列表 + rollup 规则）、`GET /health`、`GET /stats`、`GET /metrics`（Prometheus 文本）、`GET /api/v1/measurements`
  - `POST /api/v1/write`（单点 / `{"measurement","points":[...]}` / 数组，时间戳支持毫秒数字或 ISO-8601 字符串）
  - `POST /api/v1/query_raw`（from/to/tags/where/match/order/limit/offset）
  - `POST /api/v1/query`（聚合：measurement/field/agg/from/to/interval/timeOffset/quantile/groupBy/fill/tags/match/limit/offset）
  - `POST /api/v1/sql`（JSON `{"sql":"..."}` 或请求体直接为 SQL 文本；响应额外包含 `scanned_points`）
  - 管理/元数据端点：`GET /api/v1/series?measurement=`（标签序列）、`GET /api/v1/tags?measurement=`（标签键与取值）、`GET /api/v1/rollups`、`POST /api/v1/rollup`（`{"id","upto"}`，省略 id 执行全部规则）、`POST /api/v1/delete`（`type = range / before / series / measurement / retention`）、`POST /api/v1/compact`（`measurement` 可选，`from/to` 可选）、`POST /api/v1/snapshot`（`{"dir":"..."}`）
- **内置可观测性前端控制台（v3.2.0）**：`TsdbHttpServer` 直接托管 `GET /dashboard`，浏览器打开即可使用；单页 HTML + 原生 CSS/JS + Canvas 图表，零外部资源。
  - **总览**：KPI（点数/序列/分区/段/存储/WAL/内存/错误/延迟）、实时吞吐与延迟/块缓存趋势（基于两次轮询的计数器增量计算）、Measurement 列表（字段 Schema、点数、序列数、存储、时间范围、一键跳到趋势）、慢操作记录、原始指标 JSON。
  - **数据浏览**：按 measurement / 数值字段 / 聚合函数 / 时间间隔 / 时间范围查询聚合趋势，支持按标签 `groupBy` 多序列折线图、Canvas 悬停提示与原始点表格。
  - **SQL 控制台**：执行 SQL 子集并展示结果表、行数/列数/耗时/扫描点数与错误信息，示例查询一键填充。
  - **元数据与运维**：Rollup 规则列表与一键运行、标签键值/序列列表浏览、创建一致性快照、跨分区段合并（带确认）。
  - 前端每 2/5/10 秒轮询 `/api/v1/overview`（可暂停），断线自动标记离线；样式适配桌面与移动端。
- **一致性快照与校验**：`db.snapshot(dir)` 在写锁内先 flush，再把 `manifest.zts`、生效段文件与 `rollups.json` 复制到空目录，写出带每个文件大小与 SHA-256 的 `snapshot.json`（返回 `SnapshotInfo`）；`Tsdb.verifySnapshot(dir)` 逐文件校验大小与 SHA-256；快照目录可直接 `Tsdb.open(dir)` 打开，不含 WAL/LOCK。
- **多节点集群 / 分片复制（`com.zifang.z.tsdb.cluster`）**：
  - `ClusterConfig`：静态成员 URL 列表 + `replicationFactor`（默认 2）+ 请求超时。
  - `ClusterNode`：按 measurement 做 rendezvous（SHA-256 打分）哈希选主及 N 个副本；写操作同步复制到全部 owner（本地直写，远端 HTTP `/api/v1/write`），任一副本失败抛 `ZTsdbException`；读操作按 owner 顺序尝试，失败自动回退下一个副本；支持 `queryRaw`、`search`、`writeBatch`（按 measurement 分组路由）、`health()`、`stopHttp()`；管理操作 `deleteRange`、`deleteSeries`、`deleteMeasurement`、`compactRange` 按 measurement 路由并广播到全部 owner（本地直写，远端走对应 HTTP 端点），任一副本失败抛错。
  - 能力边界：无共识/选主、无自动成员发现与重新分片、无 hinted handoff；写失败可能已部分落盘，需上层重试；集群读只覆盖原始点与全文检索（跨分片聚合/SQL 未做自动 scatter-gather）。
- **持久化降采样 rollup**：`addRollup(...)` / `removeRollup(id)` / `rollupRules()` / `runRollup(id, uptoMillis)` / `runRollups(uptoMillis)`；规则（源 measurement、目标 measurement、字段、聚合、桶间隔、分位点、`watermark`）原子持久化到数据目录 `rollups.json`；`runRollup` 只处理右端 `<= uptoMillis` 的完整桶且按 `watermark` 增量推进，产出与普通写入一样先写 WAL 再进内存（目标 measurement 按同标签序列、时间戳=桶起点写入，COUNT 写 LONG，其余写 DOUBLE）。
- **降采样/聚合查询 `TsQuery`**：`groupBy` 标签、时间桶 `interval`、对齐偏移 `timeOffset`、`AVG / SUM / MIN / MAX / COUNT / FIRST / LAST / RANGE / MEDIAN / STDDEV / QUANTILE / INCREASE / RATE / DERIVATIVE`、`skip` + `limit`、`fill`（`NONE / ZERO / PREVIOUS / LINEAR / NULL`）。
- **删除与保留**：`deleteRange`、`deleteBefore`、`deleteSeries`、`deleteMeasurement`、`setRetention` + `applyRetention`；删除重写受影响分区/跨分区段并走同一提交协议（manifest + 截断 WAL），重开不复活。
- **并发**：读写锁（读查询并发；写/删/flush/compact/close 持有写锁）；块缓存独立同步。
- **观测 `TsMetrics`**：在 v2 指标基础上新增 `segment_blocks_loaded_total`、`segment_blocks_skipped_total`、`segments_pruned_total`、`background_compactions_total`、`background_compaction_time_ms`；`metricsSnapshot()` 额外暴露 `block_cache_blocks` / `block_cache_capacity`；`stats()` 不加载数据块（用段索引统计点数/序列数/时间范围）；`statsByMeasurement()` 返回按 measurement 分组的统计（同样只读段索引）。
- **打开选项 `TsdbOptions`**：`partitionMillis`、`sync`、`exclusiveLock`、`maxMemoryPoints`、`maxWalBytes`、`retentionMillis`、`backgroundCompactionMillis`、`backgroundRollup`、`blockCacheBlocks`。

## 快速开始

```java
try (Tsdb db = Tsdb.open(TsdbOptions.builder(Path.of("/data/tsdb"))
        .partitionMillis(3600_000L)
        .backgroundCompactionMillis(60_000)
        .backgroundRollup(true)
        .blockCacheBlocks(256)
        .build())) {
    db.write("http_latency", 1766000000000L,
            Map.of("host", "web-1", "env", "prod"),
            Map.of("latency", 12.5, "status", 200L, "ok", true, "msg", "GET /api ok"));

    // 原始查询 + 全文检索
    List<RawPoint> slow = db.queryRaw(RawQuery.builder("http_latency")
            .range(0, Long.MAX_VALUE)
            .where(TagMatcher.regex("host", "web-.*"))
            .filter(FieldMatcher.gt("latency", 10.0))
            .match("msg", "GET api")
            .descending().limit(100).build());
    List<RawPoint> hits = db.search("http_latency", "msg", "api");

    // SQL
    SqlResult sql = db.querySql("SELECT host, avg(latency) AS p50 FROM http_latency "
            + "WHERE time >= now() - 1h AND env = 'prod' GROUP BY time(5m), host ORDER BY time DESC LIMIT 20");

    // 5 分钟 p95，按 host 分组，空桶线性填充
    TsResult result = db.query(TsQuery.builder("http_latency")
            .range(0, Long.MAX_VALUE).field("latency").groupBy("host")
            .interval(5 * 60_000L).quantile(0.95).fill(Fill.LINEAR));

    // 跨分区段合并
    int merged = db.compactRange("http_latency", 0, Long.MAX_VALUE);

    // 持久化 rollup：每分钟 avg 落到 http_latency_rollup_60000ms
    db.addRollup("latency_1m", "http_latency", "latency", TsQuery.Agg.AVG, 60_000);
    int produced = db.runRollups(System.currentTimeMillis());
}
```

内存库：`Tsdb.inMemory()` / `Tsdb.inMemory(partitionMillis)`。

### HTTP 服务与集群

```java
Tsdb db = Tsdb.open(Path.of("/data/node0"));
TsdbHttpServer http = TsdbHttpServer.start(db, 8080);   // 也可 new TsdbHttpServer(db, "0.0.0.0", 8080).start()

// 3 节点静态集群（每个节点各自打开自己的 db 与 HTTP 服务）
ClusterConfig cfg = ClusterConfig.builder()
        .members("http://10.0.0.1:8080", "http://10.0.0.2:8080", "http://10.0.0.3:8080")
        .replicationFactor(2)
        .requestTimeoutMillis(2000)
        .build();
ClusterNode node = new ClusterNode(db, http, cfg, "http://10.0.0.1:8080");
node.write("cpu", 1766000000000L, Map.of("host", "a"), Map.of("value", 1.5)); // 同步复制到 2 个 owner
List<RawPoint> pts = node.queryRaw("cpu", 0, Long.MAX_VALUE);                 // owner 失败自动读回退
```

HTTP 示例：

```bash
# 浏览器打开 http://localhost:8080/dashboard 使用内置可观测性控制台
curl -s localhost:8080/health
curl -s localhost:8080/api/v1/overview
curl -s -X POST localhost:8080/api/v1/write -d '{"measurement":"cpu","timestamp":1000,"tags":{"host":"a"},"fields":{"v":1.5}}'
curl -s -X POST localhost:8080/api/v1/query_raw -d '{"measurement":"cpu","from":0,"to":9999}'
curl -s -X POST localhost:8080/api/v1/sql -d '{"sql":"SELECT host, avg(v) AS avg_v FROM cpu GROUP BY time(1m), host HAVING avg_v > 10 ORDER BY time DESC, host"}'
curl -s 'localhost:8080/api/v1/series?measurement=cpu'
curl -s 'localhost:8080/api/v1/tags?measurement=cpu'
curl -s -X POST localhost:8080/api/v1/rollup -d '{"id":"latency_1m","upto":1766000060000}'
curl -s -X POST localhost:8080/api/v1/delete -d '{"type":"range","measurement":"cpu","from":0,"to":1000}'
curl -s -X POST localhost:8080/api/v1/compact -d '{"measurement":"cpu"}'
curl -s -X POST localhost:8080/api/v1/snapshot -d '{"dir":"/backup/tsdb-snap"}'
# 前端控制台：浏览器打开 localhost:8080/dashboard；总览数据：curl -s localhost:8080/api/v1/overview
curl -s localhost:8080/metrics
```

### 观测

```java
db.metrics().setSlowThresholdMillis(20);
Map<String, Object> snap = db.metricsSnapshot();  // 含 segment_blocks_loaded_total / segments_pruned_total / background_compactions_total ...
String prom = db.prometheusMetrics();
TsdbStats stats = db.stats();
Map<String, TsdbStats> perMeasurement = db.statsByMeasurement();  // 按 measurement 分组的统计
```

启动 HTTP 服务后，浏览器访问 `http://<host>:<port>/dashboard` 即可打开内置观测控制台（总览 / 数据浏览 / SQL 控制台 / 元数据与运维）。

![控制台总览](_doc/assets/dashboard-overview.png)

![数据浏览](_doc/assets/dashboard-explore.png)

更多页面截图见 [`_doc/assets/`](_doc/assets/)。

## 升级说明（2.0.0 → 3.2.0）

- 段格式升级为 v3（分块 + 段级索引：块 min/max 时间、块 CRC、块/段全文 token、标签字典、序列键），仍可读 v1/v2 段；旧段在首次被重写（flush/删除合并）时升级为 v3。
- manifest 升级为 v2（段元数据新增 `seq` 与 `spanning`），仍可读 v1 manifest；v1 manifest 在下次提交时写为 v2。
- 新增公开类：`FullTextMatcher`、`TextTokenizer`（包内）、`SqlResult`、`Json`、`TsdbHttpServer`、`RollupRule`，以及 `com.zifang.z.tsdb.cluster` 下的 `ClusterConfig` / `ClusterClient` / `ClusterNode`；`SegmentCodec.Index`/`BlockMeta` 新增公开记录类型与 `tryReadIndex`/`readBlock`（包内）。原有公开 API 保持兼容。
- `Tsdb.stats()` 不再为统计序列数加载全部数据块（v3 段索引包含序列键集合）。
- 3.1.0：新增 `Tsdb.snapshot` / `Tsdb.verifySnapshot` + `SnapshotInfo`、HTTP 管理与元数据端点、SQL `HAVING` 与多列 `ORDER BY`、集群删除/合并广播；纯增量，磁盘格式与既有公开 API 不变。
- 3.2.0：新增内置可观测性前端控制台 `GET /dashboard`、总览聚合接口 `GET /api/v1/overview`、`Tsdb.statsByMeasurement()`、`TsdbOptions.backgroundRollup(boolean)`（后台维护自动推进 rollup）、SQL 响应 `scanned_points`；纯增量，磁盘格式与既有公开 API 不变。

## 写入与一致性

- `write(...)` 相当于单点 `writeBatch`。`writeBatch` 先整批校验（字段类型冲突、空标签、空字段等）→ 写 WAL → 更新内存，校验失败不留半批数据。
- 同一 `(标签集合, 时间戳)` 的重复写入按 last-write-wins 覆盖：段按 `seq` 从旧到新扫描、内存最后覆盖；跨分区段与普通分区段共存时同样按 `seq` 定序。
- 清理类操作（删除范围/序列/measurement、过期保留）会重写受影响分区并走同一提交协议；存在跨分区段的 measurement 发生删除时整测量合并去重后重写为单个跨分区段。
- 崩溃窗口覆盖（见 `_doc/001_arch/01-storage-format.md`）：写新段未提交 manifest → 孤儿清理；manifest 已提交但 WAL 未截断 → `walOffset` 跳过；WAL 已截断但 manifest 未复位 → 自动复位为 0。

## 目录结构

快照目录（`snapshot(dir)` 生成）：`manifest.zts`、`segments/seg-*.zts`、`rollups.json`（若有）与 `snapshot.json`（SHA-256 清单），无 `wal.log` / `LOCK`。

数据目录：

```
<dir>/
  LOCK               独占文件锁
  manifest.zts       提交点：v2 段清单（含 seq/spanning）+ walOffset + partitionMillis + retention + nextSegmentSeq
  rollups.json       持久化降采样规则与 watermark（原子替换）
  wal.log            WAL 帧（提交后清空）
  segments/
    seg-*.zts        v3 列式块段（兼容读 v1/v2）
```

## 边界

仍不包含（有意保持轻量）：

- 集群：无共识/选主/自动故障转移，静态成员配置，写/删除/合并要求全部 owner 成功（失败可能部分副本已生效，需上层重试），成员变更需人工同步，无自动重新分片与 hinted handoff；跨分片聚合/SQL 未做自动 scatter-gather（集群读为按 measurement 路由的原始点/全文检索）；`deleteSeries` 的标签为完整精确标签集。
- HTTP：无鉴权/TLS/限流，面向内网或本机；`com.sun.net.httpserver` 适合轻量场景；内置控制台面向本机/内网观测，写/删/合并等管理操作请在可信网络使用。
- SQL：子集语法，不支持 JOIN、子查询、多 measurement、自定义函数；`HAVING` 只能引用 SELECT 中的列别名或已选聚合函数，不支持未选聚合与聚合间算术表达式；聚合仅数值字段（`count` 可统计任意字段）；`GROUP BY` 不含标签时结果不自动附带分组标签列。
- 快照：进程内基于写锁 + flush 的冷/温快照（非硬链接或并行增量备份），期间阻塞写入；内存库不支持快照；`snapshot.json` 校验只覆盖快照生成时的清单，快照目录被打开写入后元数据不再代表当前目录。
- 文本索引：分词为 ASCII 整词 + CJK 单字/相邻 bigram，不是完整中文分词器；`MATCH` 为字段级 AND 语义，不支持短语/模糊/排序打分。
- 持久化 rollup：按 watermark 手动/由调用方触发，或开启 `backgroundCompactionMillis` + `backgroundRollup(true)` 后由后台维护线程自动推进；规则仅支持单源字段聚合到同标签序列；`uptoMillis` 之前的完整桶一旦推进不会回算，迟到数据需手工重置规则。
- 段级标签索引是段内标签值字典（用于整段排除），不是逐标签倒排求交。

## 构建与测试

```bash
mvn -o test
```

要求 JDK 17+（测试依赖 JUnit Jupiter 5.9.3，仅测试范围使用；主代码零运行时依赖）。

## 文档目录

- [`_doc/001_arch/`](_doc/001_arch/) — 架构、磁盘格式
  - [`00-overview.md`](_doc/001_arch/00-overview.md)
  - [`01-storage-format.md`](_doc/001_arch/01-storage-format.md)

---

<!-- z-opc-foundation-sibling-registry:v1 -->
## 🔗 兄弟仓全景（z-opc-foundation 组织）

本仓隶属于 [z-opc-foundation](https://github.com/orgs/z-opc-foundation/repositories) 组织——一人公司基座的全部自研件（现存 93 仓，含私有仓；口径 2026-12-30 实读 lead 兄弟仓清单）。
> 产品成线后迁出本组织的仓（z-biz-erp / z-biz-rpa 迁入 [z-biz](https://github.com/orgs/z-biz) 组织）不在本清单内；已退役仓（z-agent-proxy / z-kb / z-ontology）迁至 [z-trash](https://github.com/z-trash) 组织 archived 只读。总清单权威持有处在 [z-opc-foundation-lead](https://github.com/z-opc-foundation/z-opc-foundation-lead) `008_组织规范/005_兄弟仓清单.md`。

| 仓 | 一句话说明 |
|---|---|
| [z-agent](https://github.com/z-opc-foundation/z-agent) | 云端 Agent 平台的库与 starter——ReAct/Plan 实现 + 注册中心 + REST 网关 + 只读控制面 |
| [z-agent-kernel](https://github.com/z-opc-foundation/z-agent-kernel) | Agent 框架基座——消息/工具/记忆/provider/会话 SPI + 轻量默认实现（纯 POJO 无 Spring） |
| [z-arthas](https://github.com/z-opc-foundation/z-arthas) | 纯 z-util 生态的 Java 在线诊断工具（对标 Arthas；原名 arthas，2026-12-24 正名）——attach 运行中 JVM，watch/trace/stack/monitor/tt/jad/dump/redefine/mc/ext；1.5.0 纯反射接入 z-jvm guest VM |
| [z-asset](https://github.com/z-opc-foundation/z-asset) | 企业资产台账——实物设备全生命周期 + 域名/证书/许可到期提醒 |
| [z-beat](https://github.com/z-opc-foundation/z-beat) | 轻量服务端日志采集代理（Z-BEAT）——按 z-observer 帧协议采集上报，配 z-observer / z-olap 消费 |
| [z-biz](https://github.com/z-opc-foundation/z-biz) | 商务外壳域——客户/合同/票据/对账四聚合 |
| [z-boot](https://github.com/z-opc-foundation/z-boot) | Spring Boot Starter 聚合仓 + 版本权威（火车制）——唯一消费入口 z-boot-parent |
| [z-bot](https://github.com/z-opc-foundation/z-bot) | 本地 agent 应用——终端 CLI + HTTP/SSE web 控制台 + 多通道 gateway（飞书/钉钉/webhook） |
| [z-cache](https://github.com/z-opc-foundation/z-cache) | RESP2 协议兼容的分布式内存缓存——Java 8 + Netty，Redis 客户端零修改直连 |
| [z-camuda](https://github.com/z-opc-foundation/z-camuda) | 【已退役·归档】基于 Camunda 的工作流封装层（原 z-wf 改名，与现行 z-wf 无共同历史） |
| [z-chaos](https://github.com/z-opc-foundation/z-chaos) | 纯 z-util 生态的 Java 混沌工程/故障注入工具（对标 ChaosBlade 的 JVM 方法级注入面）——attach 运行中 JVM，不改代码不重启，对指定类/方法注入延迟/异常/返回空值/比例抽样故障，destroy/reset 秒级回滚字节码 |
| [z-cognition](https://github.com/z-opc-foundation/z-cognition) | 业务认知域/认知舱——术语/概念/证据链 + memory/kb/ontology 渐进式模块 |
| [z-community](https://github.com/z-opc-foundation/z-community) | 社区线——技术社区/学习专栏/市场资源（自 z-team-org-community 独立成仓） |
| [z-config](https://github.com/z-opc-foundation/z-config) | 分布式配置中心 + 服务注册中心（类 Nacos）——Netty 长连接推送 + React 控制台 |
| [z-coord](https://github.com/z-opc-foundation/z-coord) | 分布式协调基础层（Raft 共识 + MVCC KV + Lease + Watch + Txn + 选主/锁/服务注册 recipe）——对标 etcd/ZooKeeper 内核，z-opcs/z-rpc 已依赖 |
| [z-crm](https://github.com/z-opc-foundation/z-crm) | 客户关系管理（CRM）——客户/联系人/商机/跟进/线索/合同/回款/任务/工单 9 表 + 总览统计，一个依赖拿到全套 `/api/crm/**` 与 `/z-crm/*` 前端面 |
| [z-ctc](https://github.com/z-opc-foundation/z-ctc) | 4A 中心——认证/授权/账户/审计，多租户 JWT + SSO 跨子域 |
| [z-db](https://github.com/z-opc-foundation/z-db) | 自研 Java 17 嵌入式关系型数据库——SQL/索引/事务/WAL+快照持久化 + JDBC 驱动 |
| [z-depot](https://github.com/z-opc-foundation/z-depot) | 自研制品仓库——Maven/npm/OCI 镜像与通用制品托管，替代外部 Nexus（2026-12-30 建仓并推送骨架） |
| [z-dms](https://github.com/z-opc-foundation/z-dms) | 数据源管控底座——统一登记、统一建池、统一探活、变更统一推送 |
| [z-docdb](https://github.com/z-opc-foundation/z-docdb) | 轻量嵌入式文档数据库（JSON 文档 + 过滤器 + 更新算子 + 二级索引 + 聚合）——存储引擎复用 z-util-kv，零第三方运行时依赖 |
| [z-env](https://github.com/z-opc-foundation/z-env) | 本地中间件与基础设施环境——31 个 docker-compose 场景 + make 一键运维 |
| [z-erp](https://github.com/z-opc-foundation/z-erp) | 进销存（ERP）全栈独立仓——物料/供应商/仓库/库存/采购/销售/退货/调拨/盘点 17 表 + 总览，出入库校验库存走事务回滚（⚠ 2026-11-18 旧 z-erp 迁入 z-biz 更名 z-biz-erp；本仓为 2026-12-19 同名重建新仓，与旧仓无共同历史） |
| [z-etl](https://github.com/z-opc-foundation/z-etl) | ETL 引擎——DataX 式线性作业 + Flink 式 DAG 流管道（键控状态/水位/窗口） |
| [z-ext](https://github.com/z-opc-foundation/z-ext) | Java 扩展点框架——@ExtPoint/@ExtImpl 运行期选实现，五档侵入方式 |
| [z-fms](https://github.com/z-opc-foundation/z-fms) | 新制造财务管理系统（FMS）——总账/凭证/科目/账簿/结账/应收应付/往来/资金/费用/成本/固定资产/工资/预算/发票税务/报表/分析/驾驶舱 16 域 + z-meta 元数据仓，`/api/fms/**` 与 `/z-fms/*` |
| [z-frontend-chart](https://github.com/z-opc-foundation/z-frontend-chart) | 平台共享图表包 @yuku123/z-frontend-chart——自研零依赖 Canvas 2D 引擎（16 类图型）+ ECharts 适配层 + ChartOption 契约（2026-12-19 自 z-frontend-render 隔离；0.3.0 图型大扩展） |
| [z-frontend-common](https://github.com/z-opc-foundation/z-frontend-common) | 全仓共享前端基座——AppLayout/LoginPage 等前端规范的唯一承载 |
| [z-frontend-markdown](https://github.com/z-opc-foundation/z-frontend-markdown) | Markdown 通用共享组件包（npm）——MarkdownLiveEditor/NoteMarkdown/MermaidBlock 单一真源 |
| [z-frontend-render](https://github.com/z-opc-foundation/z-frontend-render) | 平台共享前端渲染引擎——后端 schema 是唯一事实源，报表与低代码共用 |
| [z-graph](https://github.com/z-opc-foundation/z-graph) | 独立图数据库——MVCC 版本链存储 + OpenCypher 子集 + Bolt 风格协议 + React 控制台 |
| [z-gw](https://github.com/z-opc-foundation/z-gw) | 自研高性能 API 网关——Netty 手写运行时，Route/Predicate/Filter 模型可嵌 Spring Boot |
| [z-indexer](https://github.com/z-opc-foundation/z-indexer) | 【已抛弃·不克隆】代码索引服务——仓库注册表 + 定时重建索引 + 符号/调用链查询（CEO 2026-12-16 口径已抛弃，能力归 z-cognition 承接） |
| [z-introduce](https://github.com/z-opc-foundation/z-introduce) | 组织仓库展示站——全仓实测元数据汇总成可搜索静态站点 |
| [z-jvm](https://github.com/z-opc-foundation/z-jvm) | 用 Java 写的迷你 JVM——自研类加载 + 字节码解释器 + 宿主互操作；1.1.0 带 guest 诊断桥（可被 z-arthas attach 观测与热替换） |
| [z-kv](https://github.com/z-opc-foundation/z-kv) | 自研 Java 17 嵌入式有序 KV 引擎——LSM-Tree/WAL/SSTable/Bloom 过滤/快照/写批/分级压缩，零第三方运行时依赖（2026-12-30 建仓并推送；此前本地无 .git） |
| [z-laya](https://github.com/z-opc-foundation/z-laya) | 本地决策模型服务与语料/训练管理台——Jev 兼容的结构化判定（choice/score/noul 带概率），自养语料与模型（2026-12-30 建仓并推送；此前本地无 .git） |
| [z-lc](https://github.com/z-opc-foundation/z-lc) | 低代码平台——DB 驱动通用 CRUD 引擎 + 报表/模型设计框架 |
| [z-llm-agent](https://github.com/z-opc-foundation/z-llm-agent) | CLI Agent 服务化——把本机 CLI agent（CC/Hermes/Qoder 等）暴露成 OpenAI 兼容对话 API |
| [z-llm-gateway](https://github.com/z-opc-foundation/z-llm-gateway) | LLM 网关——OpenAI/Anthropic 双协议面 + 多 vendor 凭据池、限流与 token 记账 |
| [z-llm-msghub](https://github.com/z-opc-foundation/z-llm-msghub) | msgHub 中心消息路由——WebSocket 中心枢纽 + Agent 侧客户端 SDK |
| [z-mcp](https://github.com/z-opc-foundation/z-mcp) | MCP 服务端 + 上游聚合网关——Java 8 手写协议层，Spring Boot 自动装配 |
| [z-meta](https://github.com/z-opc-foundation/z-meta) | 元数据管理平台——租户/应用/接口清单登记 + @BizModel 业务模型采集 |
| [z-mill](https://github.com/z-opc-foundation/z-mill) | 资料磨坊——全格式文档转 Markdown/JSON/纯文本/HTML（对标 MinerU） |
| [z-mist](https://github.com/z-opc-foundation/z-mist) | KMS 分布式密钥/秘密管理平台——集中加密存储 + Netty 协议 + starter 嵌入 |
| [z-mq](https://github.com/z-opc-foundation/z-mq) | 自研分布式消息队列——NameServer+Broker+Store，形状对标 RocketMQ、自有 Netty 协议 |
| [z-msg](https://github.com/z-opc-foundation/z-msg) | 多通道消息 + WebSocket 实时下发基础设施——短信/邮件/站内信/Webhook/IM 平台 |
| [z-observer](https://github.com/z-opc-foundation/z-observer) | 可观测性域——指标/日志/链路 + 告警引擎 |
| [z-olap](https://github.com/z-opc-foundation/z-olap) | 自研 Java 17 嵌入式列式分析与日志数仓——时间分区/WAL/列式压缩段 + SQL 分析查询 + 保留与压缩 |
| [z-opc](https://github.com/z-opc-foundation/z-opc) | 一人公司统一后端+统一前端——单 JVM all-in-one 承载协作/Agent/RPA/交易/资产等业务域与自研中间件 |
| [z-opc-foundation-lead](https://github.com/z-opc-foundation/z-opc-foundation-lead) | 组织治理大脑——事实表、强制规范、跨仓工具集、新机器恢复钥匙（本清单权威持有处） |
| [z-opcs](https://github.com/z-opc-foundation/z-opcs) | 任务撮合/服务市场——用户付费发布诉求，持有者接单完成，金额自动瓜分 |
| [z-ops](https://github.com/z-opc-foundation/z-ops) | 个人公司运维平台——部署单元/镜像构建/WebShell/K8s 巡检 + Ops Agent 执行器 |
| [z-oss](https://github.com/z-opc-foundation/z-oss) | 对象存储服务——自持 local 后端 + aliyun/s3 对接层，starter 注入 OssTemplate |
| [z-product](https://github.com/z-opc-foundation/z-product) | 产品设计信息汇总仓（开发域 PM 工件） |
| [z-qa](https://github.com/z-opc-foundation/z-qa) | 步骤式 API 链路测试平台——用例/计划/执行/报告/质量看板（对标 TestRail·MeterSphere） |
| [z-rpc](https://github.com/z-opc-foundation/z-rpc) | Java 8 + Netty RPC 框架——微内核 + SPI 插件化，形状参照 Dubbo/gRPC |
| [z-rtc](https://github.com/z-opc-foundation/z-rtc) | 生产级实时音视频基础层（WebRTC 信令 + SDP/ICE 协商 + SFU 房间转发 + 媒体轨道模型）——对标 LiveKit/Janus 传输面，JDK 17 + Netty，与 z-voice-demo（ASR/TTS 对话）分工不重叠 |
| [z-schedule](https://github.com/z-opc-foundation/z-schedule) | 分布式任务调度中枢（对标 XXL-Job）——选主 + 时间环排期，starter 嵌入宿主 |
| [z-script](https://github.com/z-opc-foundation/z-script) | 多 DSL 脚本平台 + Mock 平台——沙箱执行/版本灰度/可注册 MCP Tool，starter 内嵌 |
| [z-search](https://github.com/z-opc-foundation/z-search) | 自研 Java 17 全文检索与分析引擎——ES 风格 REST API + 控制台 |
| [z-security](https://github.com/z-opc-foundation/z-security) | 安全线缝合层（原名 z-biz-security，2026-12-15 正名）——场景化策略注册 + 四段流水线缝合与拦截判定 |
| [z-security-audit](https://github.com/z-opc-foundation/z-security-audit) | 审计与合规留痕（数据安全线留痕段）——事件模型 + 哈希链 + 事件出口 SPI + 留存期策略（原 z-audit，2026-12-21 核实 org 内已更名） |
| [z-security-baseline](https://github.com/z-opc-foundation/z-security-baseline) | 终端基线合规引擎（终端安全线预防面）——规则库 + 只读探针 + 判定 + 评分 + 报告 + CLI |
| [z-security-cloud](https://github.com/z-opc-foundation/z-security-cloud) | 云安全态势与权限治理工作台（安全线云原生面）——CSPM 配置检查 + CIEM 权限治理 + 暴露路径 |
| [z-security-compliance](https://github.com/z-opc-foundation/z-security-compliance) | 安全合规与治理工作台（安全线编排系统）——等保2.0/ISO27001 控制项 → 跨仓证据 → 四态评估 + 差距分析 |
| [z-security-detect](https://github.com/z-opc-foundation/z-security-detect) | 端点检测引擎（终端安全线判别面）——规则库 + 条件求值 + 窗口阈值 + 告警抑制 |
| [z-security-forensics](https://github.com/z-opc-foundation/z-security-forensics) | 终端取证引擎（终端安全线复盘面）——证据链 + 时间线 + 可核验取证包 |
| [z-security-llm](https://github.com/z-opc-foundation/z-security-llm) | LLM 应用安全守卫与评测工作台（安全线 AI 攻击面）——四点位护栏 + 工具分级策略 + 红队评测 |
| [z-security-mask](https://github.com/z-opc-foundation/z-security-mask) | 脱敏与遮蔽引擎（数据安全线脱敏段）——按敏感命中位置遮蔽，策略即数据（原 z-mask，2026-12-21 核实已更名） |
| [z-security-network](https://github.com/z-opc-foundation/z-security-network) | 网络安全策略审计台（安全线网络面）——规则表审计 + 遮蔽/冗余 + 推断暴露面 + 分段合规 |
| [z-security-redteam](https://github.com/z-opc-foundation/z-security-redteam) | 紫队与检测覆盖度工作台（安全线红队侧）——威胁画像 + 假设 + 覆盖度 + 检测工程待办 |
| [z-security-response](https://github.com/z-opc-foundation/z-security-response) | 响应处置引擎（终端安全线动手面）——剧本 + 审批闸 + 执行器 + 回滚 |
| [z-security-secret](https://github.com/z-opc-foundation/z-security-secret) | 凭据泄露检测台（安全线 secret 扫描面）——规则 + 掩码指纹 + 白名单 + 准入闸（不存原文不验活） |
| [z-security-sense](https://github.com/z-opc-foundation/z-security-sense) | 敏感识别与分类分级引擎（数据安全线底座）——规则目录 + 可插拔识别器 + 分类分级（原 z-sense，2026-12-21 核实已更名） |
| [z-security-supplychain](https://github.com/z-opc-foundation/z-security-supplychain) | 软件供应链安全与准入工作台（安全线供应链面）——SBOM + 依赖漏洞 + 许可证 + 制品验签 + 准入闸 |
| [z-security-telemetry](https://github.com/z-opc-foundation/z-security-telemetry) | 终端采集与遥测引擎（终端安全线事实来源）——事件模型 + 5 类探测器 + 编排 + 去重 + NDJSON 导出 |
| [z-security-threatintel](https://github.com/z-opc-foundation/z-security-threatintel) | 威胁情报与狩猎工作台（终端安全线情报面）——IOC 库 + 导入校验 + 指标比对 + 狩猎 |
| [z-security-threatmodel](https://github.com/z-opc-foundation/z-security-threatmodel) | 威胁建模与风险评估工作台（安全线设计期）——DFD + STRIDE + 攻击树 + DREAD + 覆盖矩阵 |
| [z-security-vuln](https://github.com/z-opc-foundation/z-security-vuln) | 脆弱性管理工作台（安全线处置闭环）——漏洞/资产目录 + 状态机 + SLA + 例外到期 + 逾期复测 |
| [z-security-watermark](https://github.com/z-opc-foundation/z-security-watermark) | 水印引擎（数据安全线水印段）——显式文字/图片隐写/盲水印，三种技术成对「打+验」（原 z-watermark，2026-12-21 核实已更名） |
| [z-skill](https://github.com/z-opc-foundation/z-skill) | Skill 平台聚合器——归一化各家 Skill 形状，再按各家 API 形状发回 |
| [z-surl](https://github.com/z-opc-foundation/z-surl) | 短网址服务——短码生成/解析/命中统计，starter 一行集成 |
| [z-task](https://github.com/z-opc-foundation/z-task) | 任务协作平台——项目空间/看板/任务卡片（看板范式，对标 Trello·Teambition） |
| [z-team](https://github.com/z-opc-foundation/z-team) | 数字员工协同域——全栈独立仓，自 z-opc 毕业 |
| [z-trade](https://github.com/z-opc-foundation/z-trade) | 交易域独立仓——自 z-opc reactor 迁出 |
| [z-training](https://github.com/z-opc-foundation/z-training) | 培训线——课程/路径/考试/素材/视频/积分（自 z-team-org-learning 独立成仓并更名 training） |
| [z-tsdb](https://github.com/z-opc-foundation/z-tsdb) | 自研 Java 17 嵌入式时序数据库——标签索引/时间分区/WAL/列式压缩段 + 降采样聚合 **（本仓）** |
| [z-util](https://github.com/z-opc-foundation/z-util) | 底层 Java 工具库——89 个模块 POM，Java 8/17 口径，按需引用按需升级 |
| [z-vector](https://github.com/z-opc-foundation/z-vector) | 自研 Java 向量数据库——嵌入式+可独立部署，ANN+Payload 过滤，兼容 Qdrant REST |
| [z-voice-demo](https://github.com/z-opc-foundation/z-voice-demo) | 语音链路 demo——流式识别→kernel LLM→流式 TTS→可打断 的契约验证实现 |
| [z-webide](https://github.com/z-opc-foundation/z-webide) | 企业级 WebIDE 后端——Git 仓/共享目录秒变 code-server 实例，全生命周期管理 |
| [z-wf](https://github.com/z-opc-foundation/z-wf) | 自研流程引擎——不依赖 Camunda/Flowable，定义层与运行时全自研 |
