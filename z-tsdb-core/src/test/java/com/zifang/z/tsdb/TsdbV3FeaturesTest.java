package com.zifang.z.tsdb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TsdbV3FeaturesTest {
    private static final long BASE = 1_700_000_000_000L;

    private static RawPoint point(List<RawPoint> pts, long ts) {
        return pts.stream().filter(p -> p.timestamp() == ts).findFirst().orElse(null);
    }

    @Test
    void lazyBlockLoadingAndBlockIndexPruning(@TempDir Path dir) {
        long partition = 3_600_000L;
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(dir).partitionMillis(partition).build())) {
            for (int i = 0; i < 1000; i++) {
                db.write("cpu", BASE + i, Map.of("host", "a"), Map.of("value", (double) i));
            }
            db.flush();
            assertEquals(1, ((Number) db.metricsSnapshot().get("segments")).intValue());
            assertTrue(Files.exists(dir.resolve("segments")));
        }
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(dir).partitionMillis(partition).blockCacheBlocks(256).build())) {
            Map<String, Object> snap = db.metricsSnapshot();
            assertEquals(0L, ((Number) snap.get("segment_blocks_loaded_total")).longValue());
            // 4 blocks (256*3 + 232)
            List<RawPoint> firstTen = db.queryRaw("cpu", BASE, BASE + 10, Map.of());
            assertEquals(10, firstTen.size());
            snap = db.metricsSnapshot();
            assertEquals(1L, ((Number) snap.get("segment_blocks_loaded_total")).longValue());
            assertEquals(3L, ((Number) snap.get("segment_blocks_skipped_total")).longValue());
            // 命中缓存，不重复加载
            db.queryRaw("cpu", BASE, BASE + 10, Map.of());
            assertEquals(1L, ((Number) db.metricsSnapshot().get("segment_blocks_loaded_total")).longValue());
            // 窄范围只加载一个块
            List<RawPoint> mid = db.queryRaw("cpu", BASE + 520, BASE + 530, Map.of());
            assertEquals(10, mid.size());
            assertEquals(520.0, ((Number) mid.get(0).field("value")).doubleValue());
            assertEquals(2L, ((Number) db.metricsSnapshot().get("segment_blocks_loaded_total")).longValue());
            // 范围外的块全部跳过
            long skippedBefore = ((Number) db.metricsSnapshot().get("segment_blocks_skipped_total")).longValue();
            db.queryRaw("cpu", BASE + 900, BASE + 1000, Map.of());
            long skippedAfter = ((Number) db.metricsSnapshot().get("segment_blocks_skipped_total")).longValue();
            assertEquals(skippedBefore + 3, skippedAfter);
        }
    }

    @Test
    void segmentLevelTagDictionaryPruning(@TempDir Path dir) {
        long partition = 1000L;
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(dir).partitionMillis(partition).build())) {
            db.write("m", 1000, Map.of("host", "a"), Map.of("v", 1L));
            db.write("m", 1100, Map.of("host", "a"), Map.of("v", 2L));
            db.write("m", 2100, Map.of("host", "b"), Map.of("v", 3L));
            db.write("m", 3100, Map.of("host", "c"), Map.of("v", 4L));
            db.flush();
        }
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(dir).partitionMillis(partition).build())) {
            assertTrue(db.tagValues("m", "host").containsAll(List.of("a", "b", "c")));
            List<RawPoint> a = db.queryRaw("m", Long.MIN_VALUE, Long.MAX_VALUE, Map.of("host", "a"));
            assertEquals(2, a.size());
            assertTrue(((Number) db.metricsSnapshot().get("segments_pruned_total")).longValue() >= 2);
            // 只查分区候选裁剪也能正确返回空
            assertTrue(db.queryRaw("m", Long.MIN_VALUE, Long.MAX_VALUE, Map.of("host", "nope")).isEmpty());
            // 跨分区 tagIndex 在 reopen 后仍然正确
            assertEquals(1, db.tagKeys("m").size());
            assertEquals(1, db.queryRaw("m", 1000, 1100, Map.of("host", "a")).size());
        }
    }

    @Test
    void fullTextSearchArabicAndChineseWithPruning(@TempDir Path dir) {
        long partition = 3_600_000L;
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(dir).partitionMillis(partition).build())) {
            db.write("notes", BASE + 1, Map.of(), Map.of("msg", "Error connecting to database"));
            db.write("notes", BASE + 2, Map.of(), Map.of("msg", "数据库连接超时"));
            db.write("notes", BASE + 3, Map.of(), Map.of("msg", "normal request"));
            for (int i = 0; i < 300; i++) {
                db.write("logs", BASE + i, Map.of(), Map.of("msg", i == 299 ? "needle in haystack" : "ordinary log line"));
            }
            db.flush();
            // 内存 + 段混合检索：先写一条不 flush
            db.write("notes", BASE + 4, Map.of(), Map.of("msg", "another database error"));
        }
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(dir).partitionMillis(partition).build())) {
            assertEquals(2, db.search("notes", "msg", "database").size());
            List<RawPoint> zh = db.search("notes", "msg", "数据库");
            assertEquals(1, zh.size());
            assertEquals("数据库连接超时", zh.get(0).field("msg"));
            assertEquals(1, db.search("notes", "msg", "连接").size());
            // 段级全文裁剪：logs 段只有后 44 个点所在块含 needle
            Map<String, Object> before = db.metricsSnapshot();
            long loadsBefore = ((Number) before.get("segment_blocks_loaded_total")).longValue();
            List<RawPoint> hit = db.search("logs", "msg", "needle");
            assertEquals(1, hit.size());
            assertEquals(BASE + 299, hit.get(0).timestamp());
            Map<String, Object> after = db.metricsSnapshot();
            assertEquals(loadsBefore + 1, ((Number) after.get("segment_blocks_loaded_total")).longValue());
            assertTrue(((Number) after.get("segment_blocks_skipped_total")).longValue() >= 1);
            // 聚合查询也支持 match 过滤
            TsResult res = db.query(TsQuery.builder("notes").field("msg").agg(TsQuery.Agg.COUNT)
                    .match("msg", "database"));
            assertEquals(1, res.series().size());
            assertEquals(2.0, res.series().get(0).buckets().get(0).value(), 0.0);
            // 索引剪掉不存在词（段级 textDictionary 直接排除）
            long prunedBefore = ((Number) db.metricsSnapshot().get("segments_pruned_total")).longValue();
            assertTrue(db.search("logs", "logs" + "x", "zzz").isEmpty());
            assertTrue(db.search("logs", "msg", "不存在词汇").isEmpty());
            assertEquals(prunedBefore + 2, ((Number) db.metricsSnapshot().get("segments_pruned_total")).longValue());
        }
    }

    @Test
    void compactRangeCreatesSpanningSegmentAndDeduplicatesAcrossSegments(@TempDir Path dir) {
        long partition = 1000L;
        long base = 1_000_000L;
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(dir).partitionMillis(partition).build())) {
            db.write("cpu", base + 100, Map.of("host", "a"), Map.of("v", 1L));
            db.write("cpu", base + 500, Map.of("host", "a"), Map.of("v", 2L));
            db.flush();
            db.write("cpu", base + 1500, Map.of("host", "b"), Map.of("v", 3L));
            db.flush();
            db.write("cpu", base + 2500, Map.of("host", "a"), Map.of("v", 4L));
            db.flush();
            assertEquals(3, ((Number) db.metricsSnapshot().get("segments")).intValue());

            int total = db.compactRange("cpu", base, base + 3000);
            assertEquals(4, total);
            assertEquals(1, ((Number) db.metricsSnapshot().get("segments")).intValue());
            assertEquals(4L, ((Number) db.metricsSnapshot().get("disk_points")).longValue());
            List<RawPoint> all = db.queryRaw("cpu", Long.MIN_VALUE, Long.MAX_VALUE, Map.of());
            assertEquals(4, all.size());
            assertEquals(1L, all.get(0).field("v"));
            assertEquals(4L, all.get(3).field("v"));
            // 无候选/不足两段时 no-op
            assertEquals(0, db.compactRange("cpu", base + 5000, base + 6000));
        }
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(dir).partitionMillis(partition).build())) {
            assertEquals(4, db.queryRaw("cpu", Long.MIN_VALUE, Long.MAX_VALUE, Map.of()).size());
            // 跨分区段与普通分区段共存：后写入的同 (序列, 时间戳) 覆盖旧值，且只出现一次
            long base2 = base;
            // reopen 后继续写 base2 分区的新点：先写一个全新点，再覆盖 spanned 中的旧点 p1(base+500)
            db.write("cpu", base + 500, Map.of("host", "a"), Map.of("v", 20L));
            db.write("cpu", base + 600, Map.of("host", "a"), Map.of("v", 21L));
            db.flush();
            List<RawPoint> all = db.queryRaw("cpu", Long.MIN_VALUE, Long.MAX_VALUE, Map.of());
            assertEquals(5, all.size());
            RawPoint overridden = point(all, base + 500);
            assertNotNull(overridden);
            assertEquals(20L, overridden.field("v"));
            // 删除跨分区段中的一段范围
            db.deleteRange("cpu", base + 1000, base + 2000);
            List<RawPoint> afterDelete = db.queryRaw("cpu", Long.MIN_VALUE, Long.MAX_VALUE, Map.of());
            assertEquals(4, afterDelete.size());
            assertTrue(db.queryRaw("cpu", base + 1000, base + 2000, Map.of("host", "b")).isEmpty());
            assertEquals(21L, point(afterDelete, base + 600).field("v"));
        }
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(dir).partitionMillis(partition).build())) {
            List<RawPoint> all = db.queryRaw("cpu", Long.MIN_VALUE, Long.MAX_VALUE, Map.of());
            assertEquals(4, all.size());
            assertEquals(20L, point(all, base + 500).field("v"));
            assertEquals(21L, point(all, base + 600).field("v"));
        }
    }

    @Test
    void backgroundCompactionFlushesDirtyMemoryAndAppliesRetention(@TempDir Path dir) throws Exception {
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(dir).backgroundCompactionMillis(30).build())) {
            for (int i = 0; i < 50; i++) {
                db.write("cpu", BASE + i, Map.of(), Map.of("v", (long) i));
            }
            assertTrue(((Number) db.metricsSnapshot().get("memory_points")).longValue() > 0);
            long deadline = System.currentTimeMillis() + 5000;
            boolean flushed = false;
            while (System.currentTimeMillis() < deadline) {
                Map<String, Object> snap = db.metricsSnapshot();
                if (((Number) snap.get("background_compactions_total")).longValue() > 0
                        && ((Number) snap.get("memory_points")).longValue() == 0
                        && ((Number) snap.get("segments")).longValue() >= 1) {
                    flushed = true;
                    break;
                }
                Thread.sleep(30);
            }
            assertTrue(flushed, "后台维护线程应在超时前完成 flush");
            assertEquals(50, db.queryRaw("cpu", Long.MIN_VALUE, Long.MAX_VALUE, Map.of()).size());
            assertTrue(((Number) db.metricsSnapshot().get("background_compaction_time_ms")).longValue() >= 0);
        }
        Path retDir = dir.resolve("retention");
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(retDir).backgroundCompactionMillis(30)
                .retentionMillis(1000).build())) {
            long now = System.currentTimeMillis();
            db.write("m", now - 60_000, Map.of(), Map.of("v", 1L));
            db.write("m", now, Map.of(), Map.of("v", 2L));
            long deadline = System.currentTimeMillis() + 5000;
            boolean cleaned = false;
            while (System.currentTimeMillis() < deadline) {
                List<RawPoint> pts = db.queryRaw("m", Long.MIN_VALUE, Long.MAX_VALUE, Map.of());
                if (pts.size() == 1 && pts.get(0).timestamp() == now) {
                    cleaned = true;
                    break;
                }
                Thread.sleep(30);
            }
            assertTrue(cleaned, "后台保留期清理应删除过期点并保留新点");
        }
    }

    @Test
    void inMemoryDeleteAndReopenManifestV2(@TempDir Path dir) {
        try (Tsdb db = Tsdb.inMemory()) {
            db.write("m", 10, Map.of("k", "a"), Map.of("v", 1L));
            db.write("m", 20, Map.of("k", "b"), Map.of("v", 2L));
            db.deleteSeries("m", Map.of("k", "a"));
            assertEquals(1, db.queryRaw("m", Long.MIN_VALUE, Long.MAX_VALUE, Map.of()).size());
        }
        // manifest v2 保存 seq/spanning，重开后 tag 索引与数据一致
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(dir).partitionMillis(1000).build())) {
            db.write("e", 1000, Map.of("k", "a"), Map.of("v", 1L));
            db.flush();
            db.deleteRange("e", 1000, 1001);
            db.write("e", 1500, Map.of("k", "a"), Map.of("v", 2L));
        }
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(dir).partitionMillis(1000).build())) {
            List<RawPoint> pts = db.queryRaw("e", Long.MIN_VALUE, Long.MAX_VALUE, Map.of());
            assertEquals(1, pts.size());
            assertEquals(1500, pts.get(0).timestamp());
            assertEquals(2L, pts.get(0).field("v"));
            assertTrue(db.metricsSnapshot().containsKey("block_cache_blocks"));
        }
    }
}
