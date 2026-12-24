# 00 · 总体设计

> 口径截至 2026-12-24 `main`。README 的「特性 / 快速开始 / 写入与一致性 / 边界」是逐条细节的权威位置，本文只讲**架构切分与持久化**。

## 1. 这仓解决什么问题

自研 Java 17 嵌入式时序数据库，零运行时第三方依赖，面向进程内指标/监控/传感器等时间序列数据。

## 2. 数据模型与目录结构

```
<dir>/
  wal.log             WAL 帧（flush 后清空）
  segments/
    seg-*.zts         列式压缩段文件
```

- **数据模型**：measurement + 毫秒时间戳 + 字符串标签（tags）+ 强类型字段（DOUBLE / LONG / STRING / BOOLEAN，字段类型首次写入自动登记，冲突报错）。
- **时间分区与标签索引**：默认按小时分区（可配 `partitionMillis`），按 `tagKey=value -> 分区集合` 维护内存标签索引，查询先裁剪分区。
- **WAL 持久化**：`wal.log` 帧 `[magic][len][crc32][payload]`，每批写入先写 WAL；打开时重放并截断半截/损坏尾帧。
- **列式压缩段**：`segments/*.zts` 整体 CRC32 + 原子写入；时间戳 delta-of-delta zigzag varint、标签字典 + varint 索引、字段 presence 位图。
- **压缩/落盘**：`flush()` 合并内存点与旧段生成新段、清理旧段并截断 WAL；`close()` 自动 flush；保留策略与降采样聚合（见 README「特性」）。

## 3. 已知边界

当前不包含：SQL 查询语言、HTTP/远程协议、多节点集群/分片复制、复杂文本索引、持续后台 compaction 线程；聚合基于内存扫描，适合单机嵌入式场景。
