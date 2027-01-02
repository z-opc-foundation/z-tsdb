# z-tsdb

自研 Java 17 嵌入式时序数据库，零运行时第三方依赖，面向进程内指标/监控/传感器等时间序列数据。

## 特性

- **数据模型**：measurement + 毫秒时间戳 + 字符串标签（tags）+ 强类型字段（DOUBLE / LONG / STRING / BOOLEAN，字段类型首次写入自动登记，冲突报错）。
- **去重语义（last-write-wins）**：同一 measurement 下 `(标签集合, 时间戳)` 唯一标识一个点，后写入覆盖先写入；内存、批内、flush、WAL 重放、重开后查询都按同一语义去重（`points_deduped_total` 计数）。
- **时间分区与标签索引**：默认按小时分区（可配 `partitionMillis`，持久化在 manifest 中，重开不一致直接报错），按 `tagKey=value -> 分区集合` 维护内存标签倒排索引，等值匹配器先裁剪分区。
- **崩溃一致持久化（manifest + WAL + 段）**：
  - `manifest.zts` 是唯一提交点：记录生效段清单、WAL 已覆盖偏移 `walOffset`、`partitionMillis`、`retentionMillis`、下一段序号，CRC32 保护、临时文件 + 原子改名。
  - `wal.log` 帧格式 `[magic][len][crc32][payload]`，每批写入先写 WAL 再更新内存；打开时从 manifest 的 `walOffset` 起重放并截断半截/损坏尾帧。
  - 提交顺序：写新段 → 提交 manifest（`walOffset = 当前 WAL 大小`）→ 删除旧段 → 截断 WAL → 提交 manifest（`walOffset = 0`）。任意一步崩溃都不会丢数据、不会把已删数据复活、不会重复加载。
  - 打开时自动清理崩溃残留（不在 manifest 清单里的 `seg-*.zts` 孤儿段与 `*.tmp`）；清单内段缺失/损坏或出现无法识别的 `.zts` 文件直接报错（fail-fast）。
  - 数据目录独占文件锁 `LOCK`（默认开启，可用 `TsdbOptions.exclusiveLock(false)` 关闭）；`close()` 释放。
- **列式压缩段（格式 v2，兼容读取 v1）**：`segments/seg-*.zts`，文件整体 CRC32 + 原子写入。编码：时间戳 delta-of-delta zigzag varint；标签字典 + varint 索引；字段 presence 位图；**DOUBLE 用 Gorilla 按位异或位流**（控制位 + 首/尾零窗口复用，MSB-first 位打包）；LONG 差值 varint；STRING 字典；BOOLEAN 位打包。
- **压缩/落盘与自动 flush**：`flush()`（`compact()` 同义）合并内存点与旧段、去重生成新段并提交；`close()` 自动 flush；`TsdbOptions` 可配 `maxMemoryPoints` / `maxWalBytes`，任一阈值触发自动 flush（`auto_flushes_total`）。
- **原始点查询**：
  - `queryRaw(measurement, from, to, tagFilters)`（兼容旧 API），闭开区间 `[from, to)`，按时间升序、已去重。
  - `RawQuery` 构建器：`where(TagMatcher...)`、`filter(FieldMatcher...)`、`wherePoint(predicate)`、`order(DESC)`、`offset` / `limit`。
  - 便捷重载 `queryRaw(measurement, from, to, tagFilters, predicate)`；`count(...)`、`latest(...)` 走独立扫描路径（不排序）。
- **标签匹配器 `TagMatcher`**：`=`、`!=`、`=~`（全串正则）、`!~`、`in`、`exists`、`notExists`；`!=` / `!~` 对缺失标签同样成立。
- **字段谓词 `FieldMatcher`**：`EQ / NEQ / GT / GTE / LT / LTE / EXISTS`，在聚合/原始查询前过滤点（数值比较走 double）。
- **降采样/聚合查询**：`TsQuery` + `query()`，支持 `groupBy` 标签（缺失标签归入 `""` 分组）、时间桶 `interval`、时间对齐偏移 `timeOffset`、聚合 `AVG / SUM / MIN / MAX / COUNT / FIRST / LAST / RANGE / MEDIAN / STDDEV / QUANTILE(quantile(p)) / INCREASE / RATE / DERIVATIVE`、`skip` + `limit`。
- **空桶填充 `Fill`**：`NONE`（默认）/ `ZERO` / `PREVIOUS` / `LINEAR` / `NULL`（需要有限 `[from, to)` 与 `interval`，空桶 `Bucket.isNull()` 为 true、value 为 NaN）。
- **元数据与统计**：`tagKeys(measurement)`、`tagValues(measurement, tagKey)`、`series(measurement)`、`seriesCount(measurement)`、`stats()` 返回 `TsdbStats`（点数/序列数/分区数/段数/段字节/WAL 字节/时间范围）。
- **删除与保留**：`deleteRange(measurement, from, to)`、`deleteBefore(cutoff)`、`deleteSeries(measurement, exactTags)`、`deleteMeasurement(measurement)`、`setRetention(millis)` + `applyRetention(nowMillis)`；删除会重写受影响分区并提交 manifest + 清空 WAL，重开不复活；retention 持久化在 manifest。
- **并发**：读写锁（读查询并发，写/删/flush/close 串行持有写锁）。
- **自带观测 `TsMetrics`**：写入次数/批次数/写入点数、查询次数、错误数、慢操作环形缓存（默认阈值 50ms，可调）、flush / auto-flush 次数与耗时、删除点数、去重点数、WAL 字节、manifest 提交次数、查询扫描/返回点数；`tsdb.metricsSnapshot()` 额外暴露 measurements/partitions/segments/memory_points/disk_points/points/segment_bytes/retention_millis/in_memory/wal_file_bytes；`tsdb.prometheusMetrics()` 输出 `ztsdb_*` 指标。
- **打开选项 `TsdbOptions`**：`partitionMillis`、`sync`（fsync）、`exclusiveLock`、`maxMemoryPoints`、`maxWalBytes`、`retentionMillis`。

## 快速开始

```java
try (Tsdb db = Tsdb.open(Path.of("/data/tsdb"), 3600_000L)) {
    db.write("http_latency", 1766000000000L,
            Map.of("host", "web-1", "env", "prod"),
            Map.of("latency", 12.5, "status", 200L, "ok", true));

    // 原始查询：[from, to)，带标签匹配器 + 字段谓词 + 降序分页
    List<RawPoint> slow = db.queryRaw(RawQuery.builder("http_latency")
            .range(0, Long.MAX_VALUE)
            .where(TagMatcher.regex("host", "web-.*"), TagMatcher.neq("env", "dev"))
            .filter(FieldMatcher.gt("latency", 10.0))
            .descending().limit(100).build());

    // 5 分钟 p95，按 host 分组，空桶线性填充
    TsResult result = db.query(TsQuery.builder("http_latency")
            .range(startMillis, endMillis)
            .field("latency")
            .tag("env", "prod")
            .groupBy("host")
            .interval(5 * 60_000L)
            .quantile(0.95)
            .fill(Fill.LINEAR));
    for (TsResult.Series s : result.series()) {
        for (TsResult.Bucket b : s.buckets()) {
            if (!b.isNull()) {
                System.out.println(s.tags() + " " + b.timestamp() + " -> " + b.value() + " (n=" + b.count() + ")");
            }
        }
    }

    // 计数器每秒速率（自动处理归零重置）
    TsResult rate = db.query(TsQuery.builder("http_latency")
            .range(0, Long.MAX_VALUE).field("requests").interval(60_000).agg(TsQuery.Agg.RATE));

    db.flush();              // 生成列式段文件并提交 manifest、清空 WAL
}
```

内存库：`Tsdb.inMemory()` / `Tsdb.inMemory(partitionMillis)`。

### 打开选项与自动 flush

```java
try (Tsdb db = Tsdb.open(TsdbOptions.builder(Path.of("/data/tsdb"))
        .partitionMillis(3600_000L)
        .sync(true)                 // WAL / 段 / manifest 每次 fsync
        .exclusiveLock(true)        // 默认开启，防止两个实例写同一目录
        .maxMemoryPoints(50_000)    // 内存点数阈值，触发自动 flush
        .maxWalBytes(8 * 1024 * 1024)
        .retentionMillis(7 * 24 * 3600_000L)
        .build())) {
    // ...
}
```

### 观测

```java
db.metrics().setSlowThresholdMillis(20);
Map<String, Object> snap = db.metricsSnapshot();
String prom = db.prometheusMetrics();
List<Map<String, Object>> slow = db.metrics().slowOpRows();
TsdbStats stats = db.stats();
```

## 写入与一致性

- `write(...)` 相当于单点 `writeBatch`。`writeBatch` 先整批校验（字段类型冲突、空标签、空字段等）→ 写 WAL → 更新内存，校验失败不留半批数据。
- 同一 `(标签集合, 时间戳)` 的重复写入按 **last-write-wins** 覆盖：内存用 `LinkedHashMap` 按 `(序列键, 时间戳)` 去重，查询合并段与内存时内存后写覆盖段内旧值，flush 合并时同样去重。
- 显式 `flush()` 将每个分区的内存点与旧段合并为新的列式段并提交 manifest；`close()` 自动调用。
- 清理类操作（删除范围/序列/measurement、过期保留）会重写受影响分区并走同一套提交协议，保证 WAL 中不会残留已删除数据。
- 崩溃窗口覆盖（见 `_doc/001_arch/01-storage-format.md`）：段已写但 manifest 未提交 → 新段成为孤儿被清理，旧 manifest + 完整 WAL 重放；manifest 已提交但 WAL 未截断 → manifest 的 `walOffset` 跳过已覆盖字节；WAL 已截断但 manifest 未复位 → 打开时发现 WAL 大小小于 `walOffset`，自动复位为 0。

## 升级说明（1.0.0 → 2.0.0）

- 段格式升级为 v2（增加 min/max 头，DOUBLE 改为 Gorilla 位流），仍可读取 v1 段。
- 新增 `manifest.zts`、`LOCK` 文件；旧目录（无 manifest）首次打开会自动扫描旧段 + 重放 WAL 并补写 manifest，之后按新协议运行。
- `SegmentCodec.Decoded` 新增 `minTimestamp()/maxTimestamp()`；新增若干类与方法（见上），原有公开 API 保持兼容。

## 目录结构

```
<dir>/
  LOCK               独占文件锁
  manifest.zts       提交点：生效段清单 + walOffset + partitionMillis + retention + 下一段序号
  wal.log            WAL 帧（flush / 提交后清空）
  segments/
    seg-*.zts        列式压缩段文件
```

## 边界

当前不包含：SQL 查询语言、HTTP/远程协议、多节点集群/分片复制、复杂文本索引、持续后台 compaction 线程、跨分区段合并、标签倒排到段级的二级索引；聚合与原始查询基于内存扫描（分区裁剪 + 段内顺序扫描），适合单机嵌入式场景。

## 构建与测试

```bash
mvn -o test
```

要求 JDK 17+（测试依赖 JUnit Jupiter 5.9.3，仅测试范围使用）。

## 文档目录

本项目文档统一收口在 `_doc/` 下（lead 002 规范八类固定编号表，桶按需存在）:

- [`_doc/001_arch/`](_doc/001_arch/) — 架构、接口、DB schema、协议、路线图
  - [`00-overview.md`](_doc/001_arch/00-overview.md) — 总体设计（架构切分、读写路径、并发与边界）
  - [`01-storage-format.md`](_doc/001_arch/01-storage-format.md) — 磁盘格式规范（manifest / WAL / 列式段 / 崩溃恢复时序）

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
