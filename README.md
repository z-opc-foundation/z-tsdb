# z-tsdb

自研 Java 17 嵌入式时序数据库，零运行时第三方依赖，面向进程内指标/监控/传感器等时间序列数据。

## 特性

- **数据模型**：measurement + 毫秒时间戳 + 字符串标签（tags）+ 强类型字段（DOUBLE / LONG / STRING / BOOLEAN，字段类型首次写入自动登记，冲突报错）。
- **时间分区与标签索引**：默认按小时分区（可配置 `partitionMillis`），按 `tagKey=value -> 分区集合` 维护内存标签索引，查询先裁剪分区。
- **WAL 持久化**：`wal.log` 帧格式 `[magic][len][crc32][payload]`，每批写入先写 WAL；打开时自动重放并截断崩溃产生的半截/损坏尾帧。
- **列式压缩段**：`segments/*.zts`，文件整体 CRC32 + 原子写入。编码：时间戳 delta-of-delta zigzag varint；标签字典 + varint 索引；字段 presence 位图；DOUBLE 按位异或 varint；LONG 差值 varint；STRING 字典；BOOLEAN 位图。
- **压缩/落盘**：`flush()` 合并内存点与旧段生成新段、清理旧段并截断 WAL；`close()` 自动 flush。
- **查询**：
  - 原始点：`queryRaw(measurement, from, to, tagFilters)`，闭开区间 `[from, to)`，按时间升序。
  - 降采样/聚合：`TsQuery` + `query()`，支持 `groupBy` 标签、时间桶 `interval`、聚合 `AVG / SUM / MIN / MAX / COUNT / FIRST / LAST`、`limit`。
  - 辅助查询：`count(...)`、`latest(...)`、`tagKeys(measurement)`、`tagValues(measurement, tagKey)`。
- **删除与保留**：`deleteRange(measurement, from, to)`、`deleteBefore(cutoff)`、`deleteMeasurement(measurement)`、`setRetention(millis)` + `applyRetention(nowMillis)`；删除后会落盘并清理 WAL，避免重开复活。
- **自带观测**：`TsMetrics` 记录写入次数/批次数/写入点数、查询次数、错误数、慢操作环形缓存（默认阈值 50ms，可调）、flush 次数与耗时、删除点数、WAL 字节与延迟统计；`tsdb.metricsSnapshot()` 额外暴露 measurements/partitions/segments/memory_points/disk_points/points/segment_bytes/retention_millis；`tsdb.prometheusMetrics()` 输出 `ztsdb_*` 指标。

## 快速开始

```java
try (Tsdb db = Tsdb.open(Path.of("/data/tsdb"), 3600_000L)) {
    db.write("http_latency", 1766000000000L,
            Map.of("host", "web-1", "env", "prod"),
            Map.of("latency", 12.5, "status", 200L, "ok", true));

    // 原始查询：[from, to)
    List<RawPoint> raw = db.queryRaw("http_latency", 0, Long.MAX_VALUE, Map.of("host", "web-1"));

    // 5 分钟均值，按 host 分组
    TsResult result = db.query(TsQuery.builder("http_latency")
            .range(0, Long.MAX_VALUE)
            .field("latency")
            .tag("env", "prod")
            .groupBy("host")
            .interval(5 * 60_000L)
            .agg(TsQuery.Agg.AVG));
    for (TsResult.Series s : result.series()) {
        for (TsResult.Bucket b : s.buckets()) {
            System.out.println(s.tags() + " " + b.timestamp() + " -> " + b.value() + " (n=" + b.count() + ")");
        }
    }

    db.flush();              // 生成列式段文件并清空 WAL
}
```

内存库：`Tsdb.inMemory()`。

### 观测

```java
db.metrics().setSlowThresholdMillis(20);
Map<String, Object> snap = db.metricsSnapshot();
String prom = db.prometheusMetrics();   // ztsdb_points_written_total / ztsdb_segments ...
List<Map<String, Object>> slow = db.metrics().slowOpRows();
```

## 写入与一致性

- `write(...)` 相当于单点 `writeBatch`。`writeBatch` 会先校验整批（字段类型冲突、空标签等）再写 WAL、再更新内存，失败不会留下半批数据。
- 显式 `flush()` 将内存数据与旧段合并为新的列式段；`close()` 自动调用。
- 清理类操作（删除范围/过期保留）会重写受影响段并调用 flush，保证 WAL 中不会残留已删除数据。

## 目录结构

```
<dir>/
  wal.log             WAL 帧（flush 后清空）
  segments/
    seg-*.zts         列式压缩段文件
```

## 边界

当前不包含：SQL 查询语言、HTTP/远程协议、多节点集群/分片复制、复杂文本索引、持续后台 compaction 线程；聚合基于内存扫描，适合单机嵌入式场景。

## 构建与测试

```bash
mvn -o test
```

要求 JDK 17+（测试依赖 JUnit Jupiter 5.9.3，仅测试范围使用）。

## 文档目录

本项目文档统一收口在 `_doc/` 下（lead 002 规范八类固定编号表，桶按需存在）:

- [`_doc/001_arch/`](_doc/001_arch/) — 架构、接口、DB schema、协议、路线图
  - [`00-overview.md`](_doc/001_arch/00-overview.md) — 总体设计（架构切分、依赖方向与已知边界）
