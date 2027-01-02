package com.zifang.z.tsdb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class TsdbTest {

    private static Map<String, String> tags(Object... kv) {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], (String) kv[i + 1]);
        return m;
    }

    private static Map<String, Object> fields(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
        return m;
    }

    @Test
    void observabilityAndMaintenanceApis(@TempDir Path dir) {
        try (Tsdb db = Tsdb.open(dir, 10_000)) {
            db.write("cpu", 1000, tags("host", "a", "dc", "bj"), fields("usage", 10.0));
            db.write("cpu", 2000, tags("host", "b", "dc", "sh"), fields("usage", 20.0));
            db.writeBatch(List.of(
                    new WritePoint("cpu", 3000, tags("host", "c", "dc", "bj"), fields("usage", 30.0)),
                    new WritePoint("mem", 1000, tags("host", "a"), fields("used", 5L))));
            assertThrows(ZTsdbException.class, () -> db.write("cpu", 4000, Map.of(), fields("usage", "bad")));

            assertEquals(3, db.count("cpu", 0, 10_000, Map.of()));
            assertEquals(2, db.count("cpu", 0, 10_000, Map.of("dc", "bj")));
            assertEquals(3000, db.latest("cpu", Map.of()).orElseThrow().timestamp());
            assertEquals(2000, db.latest("cpu", 0, 3000, Map.of()).orElseThrow().timestamp());
            assertTrue(db.latest("missing", Map.of()).isEmpty());
            assertEquals(List.of("dc", "host"), new ArrayList<>(db.tagKeys("cpu")));
            assertEquals(List.of("bj", "sh"), new ArrayList<>(db.tagValues("cpu", "dc")));
            assertTrue(db.tagKeys("missing").isEmpty());

            db.metrics().setSlowThresholdMillis(0);
            db.queryRaw("cpu", 0, 10_000, Map.of());
            List<Map<String, Object>> slow = db.metrics().slowOpRows();
            assertFalse(slow.isEmpty());
            assertTrue(String.valueOf(slow.get(0).get("op")).contains("QUERY"));

            db.flush();
            Map<String, Object> snap = db.metricsSnapshot();
            assertTrue(((Number) snap.get("writes_total")).longValue() >= 3);
            assertEquals(4L, snap.get("points_written_total"));
            assertEquals(1L, snap.get("errors_total"));
            assertEquals(2L, snap.get("measurements"));
            assertEquals(4L, snap.get("points"));
            assertTrue(((Number) snap.get("segments")).longValue() >= 2);
            assertEquals(0L, snap.get("memory_points"));
            assertTrue(((Number) snap.get("segment_bytes")).longValue() > 0);
            assertTrue(((Number) snap.get("wal_bytes_total")).longValue() > 0);
            assertTrue(((Number) snap.get("flushes_total")).longValue() >= 1);
            assertTrue(((Number) snap.get("latency_total_ms")).doubleValue() >= 0.0);
            assertTrue(((Number) snap.get("deletes_total")).longValue() == 0L);

            String prom = db.prometheusMetrics();
            assertTrue(prom.contains("ztsdb_points_written_total 4"));
            assertTrue(prom.contains("ztsdb_measurements 2"));
            assertTrue(prom.contains("ztsdb_segments "));
            assertTrue(prom.contains("ztsdb_slow_ops_cached "));

            db.deleteMeasurement("cpu");
            assertEquals(List.of("mem"), new ArrayList<>(db.measurements()));
            assertEquals(1L, db.metricsSnapshot().get("points"));
            assertEquals(3L, db.metricsSnapshot().get("deletes_total"));
            db.compact();
        }
        try (Tsdb reopened = Tsdb.open(dir, 10_000)) {
            assertEquals(List.of("mem"), new ArrayList<>(reopened.measurements()));
            assertEquals(1, reopened.count("mem", 0, 10_000, Map.of()));
        }
    }

    @Test
    void writeRawQueryTagsAndSchema() {
        try (Tsdb db = Tsdb.inMemory(1000)) {
            db.write("cpu", 1000, tags("host", "a", "dc", "bj"), fields("usage", 10.5, "cores", 4L, "ok", true, "zone", "z1"));
            db.write("cpu", 2000, tags("host", "a", "dc", "sh"), fields("usage", 20.0, "cores", 4L));
            db.write("cpu", 3000, tags("host", "b", "dc", "bj"), fields("usage", 30.0));
            db.write("cpu", 500, tags("host", "a", "dc", "bj"), fields("usage", 5.0));

            assertEquals(List.of("cpu"), new ArrayList<>(db.measurements()));
            MeasurementSchema schema = db.schema("cpu");
            assertNotNull(schema);
            assertEquals(FieldType.DOUBLE, schema.fieldType("usage"));
            assertEquals(FieldType.LONG, schema.fieldType("cores"));
            assertEquals(FieldType.BOOLEAN, schema.fieldType("ok"));
            assertEquals(FieldType.STRING, schema.fieldType("zone"));

            List<RawPoint> all = db.queryRaw("cpu", 0, 10_000, Map.of());
            assertEquals(4, all.size());
            assertEquals(500, all.get(0).timestamp());
            assertEquals(1000, all.get(1).timestamp());
            assertEquals(3000, all.get(3).timestamp());

            List<RawPoint> bj = db.queryRaw("cpu", 0, 10_000, Map.of("dc", "bj"));
            assertEquals(3, bj.size());
            assertEquals(List.of(500L, 1000L, 3000L), bj.stream().map(RawPoint::timestamp).toList());
            List<RawPoint> none = db.queryRaw("cpu", 0, 10_000, Map.of("dc", "gz"));
            assertTrue(none.isEmpty());
            List<RawPoint> range = db.queryRaw("cpu", 1000, 3000, Map.of());
            assertEquals(List.of(1000L, 2000L), range.stream().map(RawPoint::timestamp).toList());
            assertTrue(db.queryRaw("missing", 0, 10, Map.of()).isEmpty());

            assertThrows(ZTsdbException.class, () -> db.write("cpu", 4000, Map.of(), fields("usage", "oops")));
            assertThrows(ZTsdbException.class, () -> db.write("cpu", 4000, Map.of(), Map.of()));
            assertThrows(ZTsdbException.class, () -> db.write("cpu", 4000, tags("host", null), fields("usage", 1.0)));
        }
    }

    @Test
    void aggregatesDownsamplingAndGrouping() {
        try (Tsdb db = Tsdb.inMemory(10_000)) {
            for (int i = 0; i < 6; i++) {
                long ts = i * 1000L;
                db.write("http", ts, tags("host", i % 2 == 0 ? "a" : "b"), fields("latency", (double) (i + 1) * 10, "ok", true));
            }
            // host a: 10,30,50 ; host b: 20,40,60
            TsResult avg = db.query(TsQuery.builder("http")
                    .range(0, 6000).field("latency").interval(3000).agg(TsQuery.Agg.AVG).groupBy("host"));
            assertEquals(2, avg.series().size());
            TsResult.Series a = avg.series().get(0);
            assertEquals("a", a.tags().get("host"));
            assertEquals(2, a.buckets().size());
            assertEquals(0, a.buckets().get(0).timestamp());
            assertEquals(20.0, a.buckets().get(0).value(), 1e-9);
            assertEquals(2, a.buckets().get(0).count());
            assertEquals(3000, a.buckets().get(1).timestamp());
            assertEquals(50.0, a.buckets().get(1).value(), 1e-9);
            TsResult.Series b = avg.series().get(1);
            assertEquals("b", b.tags().get("host"));
            assertEquals(20.0, b.buckets().get(0).value(), 1e-9);
            assertEquals(50.0, b.buckets().get(1).value(), 1e-9);

            TsResult sum = db.query(TsQuery.builder("http").range(0, 6000).field("latency")
                    .interval(2000).agg(TsQuery.Agg.SUM).tag("host", "a"));
            assertEquals(1, sum.series().size());
            assertTrue(sum.series().get(0).tags().isEmpty());
            // buckets: [0,2000)=10 ; [2000,4000)=30 ; [4000,6000)=50
            assertEquals(3, sum.series().get(0).buckets().size());
            assertEquals(10.0, sum.series().get(0).buckets().get(0).value(), 1e-9);
            assertEquals(30.0, sum.series().get(0).buckets().get(1).value(), 1e-9);
            assertEquals(50.0, sum.series().get(0).buckets().get(2).value(), 1e-9);

            assertEquals(10.0, db.query(TsQuery.builder("http").range(0, 6000).field("latency")
                    .interval(6000).agg(TsQuery.Agg.MIN)).series().get(0).buckets().get(0).value(), 1e-9);
            assertEquals(60.0, db.query(TsQuery.builder("http").range(0, 6000).field("latency")
                    .interval(6000).agg(TsQuery.Agg.MAX)).series().get(0).buckets().get(0).value(), 1e-9);
            assertEquals(6.0, db.query(TsQuery.builder("http").range(0, 6000).field("latency")
                    .interval(6000).agg(TsQuery.Agg.COUNT)).series().get(0).buckets().get(0).value(), 1e-9);
            assertEquals(10.0, db.query(TsQuery.builder("http").range(0, 6000).field("latency")
                    .interval(6000).agg(TsQuery.Agg.FIRST)).series().get(0).buckets().get(0).value(), 1e-9);
            assertEquals(60.0, db.query(TsQuery.builder("http").range(0, 6000).field("latency")
                    .interval(6000).agg(TsQuery.Agg.LAST)).series().get(0).buckets().get(0).value(), 1e-9);

            TsResult limited = db.query(TsQuery.builder("http").range(0, 6000).field("latency")
                    .interval(1000).agg(TsQuery.Agg.AVG).limit(2));
            assertEquals(2, limited.series().get(0).buckets().size());

            TsResult global = db.query(TsQuery.builder("http").range(0, 6000).field("latency").agg(TsQuery.Agg.AVG));
            assertEquals(1, global.series().get(0).buckets().size());
            assertEquals(35.0, global.series().get(0).buckets().get(0).value(), 1e-9);

            TsResult countBool = db.query(TsQuery.builder("http").range(0, 6000).field("ok")
                    .interval(6000).agg(TsQuery.Agg.COUNT));
            assertEquals(6.0, countBool.series().get(0).buckets().get(0).value(), 1e-9);
            assertThrows(ZTsdbException.class, () -> db.query(TsQuery.builder("http").field("ok").agg(TsQuery.Agg.SUM)));
            assertThrows(ZTsdbException.class, () -> db.query(TsQuery.builder("http").field("nope").agg(TsQuery.Agg.COUNT)));
            assertTrue(db.query(TsQuery.builder("missing").field("x").agg(TsQuery.Agg.COUNT)).isEmpty());
        }
    }

    @Test
    void segmentsCompressionPersistenceAndWalRecovery(@TempDir Path dir) throws Exception {
        Path segDir = dir.resolve("segments");
        // 模拟进程崩溃：db1 不 close、不释放独占锁（exclusiveLock=false）就被 db2 接管目录
        Tsdb db1 = Tsdb.open(TsdbOptions.builder(dir).partitionMillis(10_000).exclusiveLock(false).build());
        for (int i = 0; i < 1000; i++) {
            db1.write("metric", 1_000_000L + i * 10L, tags("host", "h" + (i % 3), "env", "prod"),
                    fields("value", 100.0 + (i % 5), "count", (long) i));
        }
        db1.flush();
        long segCount;
        try (var s = Files.list(segDir)) {
            segCount = s.filter(p -> p.getFileName().toString().endsWith(".zts")).count();
        }
        assertTrue(segCount >= 1);
        assertEquals(0L, Files.size(dir.resolve("wal.log")), "flush 后 WAL 应清空");
        try (var s = Files.list(segDir)) {
            Path seg = s.filter(p -> p.getFileName().toString().endsWith(".zts")).findFirst().orElseThrow();
            long size = Files.size(seg);
            assertTrue(size < 30_000, "列式压缩段应显著小于原始点大小，实际 " + size);
        }

        db1.write("metric", 1_000_000L + 1000 * 10L, tags("host", "h0", "env", "prod"), fields("value", 200.0));
        long walSize = Files.size(dir.resolve("wal.log"));
        assertTrue(walSize > 0);
        // 模拟崩溃：WAL 尾部有半截坏帧，且 db1 未正常 close（不做 flush）
        Files.write(dir.resolve("wal.log"), new byte[]{0x01, 0x02, 0x03, 0x04, 0x05}, StandardOpenOption.APPEND);

        try (Tsdb db2 = Tsdb.open(dir, 10_000)) {
            List<RawPoint> all = db2.queryRaw("metric", 0, Long.MAX_VALUE, Map.of());
            assertEquals(1001, all.size());
            assertEquals(200.0, ((Number) all.get(1000).field("value")).doubleValue(), 1e-9);
            assertEquals(walSize, Files.size(dir.resolve("wal.log")), "应截断损坏的 WAL 尾部");
            // 段里读出的字段类型仍然保持
            assertEquals(FieldType.DOUBLE, db2.schema("metric").fieldType("value"));
            assertEquals(FieldType.LONG, db2.schema("metric").fieldType("count"));
            db2.write("metric", 1_000_000L + 1001 * 10L, tags("host", "h2", "env", "prod"), fields("value", 300.0, "count", 1001L));
        }
        try (Tsdb db3 = Tsdb.open(dir, 10_000)) {
            assertEquals(1002, db3.queryRaw("metric", 0, Long.MAX_VALUE, Map.of()).size());
            List<RawPoint> prod = db3.queryRaw("metric", 0, Long.MAX_VALUE, Map.of("host", "h0", "env", "prod"));
            assertFalse(prod.isEmpty());
            for (RawPoint p : prod) assertEquals("h0", p.tags().get("host"));
        }
        // 损坏段文件应报错
        Path badSeg = dir.resolve("segments").resolve("bad.zts");
        Files.write(badSeg, new byte[]{1, 2, 3, 4, 5, 6, 7, 8});
        assertThrows(ZTsdbException.class, () -> Tsdb.open(dir, 10_000));
    }

    @Test
    void deleteRetentionAndReopen(@TempDir Path dir) {
        try (Tsdb db = Tsdb.open(dir, 1000)) {
            for (int i = 0; i < 5; i++) {
                db.write("temp", i * 1000L, tags("sensor", "s1"), fields("v", (double) i));
                db.write("other", i * 1000L, tags("sensor", "s2"), fields("v", (double) i * 2));
            }
            db.flush();
            db.deleteRange("temp", 1000, 3000);
            assertEquals(List.of(0L, 3000L, 4000L),
                    db.queryRaw("temp", 0, 10_000, Map.of()).stream().map(RawPoint::timestamp).toList());
            assertEquals(5, db.queryRaw("other", 0, 10_000, Map.of()).size());

            db.setRetention(2500);
            db.applyRetention(5000);
            assertEquals(List.of(3000L, 4000L),
                    db.queryRaw("temp", 0, 10_000, Map.of()).stream().map(RawPoint::timestamp).toList());
            assertEquals(List.of(3000L, 4000L),
                    db.queryRaw("other", 0, 10_000, Map.of()).stream().map(RawPoint::timestamp).toList());
        }
        try (Tsdb db = Tsdb.open(dir, 1000)) {
            assertEquals(List.of(3000L, 4000L),
                    db.queryRaw("temp", 0, 10_000, Map.of()).stream().map(RawPoint::timestamp).toList());
            assertEquals(List.of(3000L, 4000L),
                    db.queryRaw("other", 0, 10_000, Map.of()).stream().map(RawPoint::timestamp).toList());
            db.deleteBefore(4000);
        }
        try (Tsdb db = Tsdb.open(dir, 1000)) {
            assertEquals(List.of(4000L),
                    db.queryRaw("temp", 0, 10_000, Map.of()).stream().map(RawPoint::timestamp).toList());
            assertTrue(db.queryRaw("temp", 0, 4000, Map.of()).isEmpty());
        }
    }

    @Test
    void writeBatchAtomicAndClosedErrors() {
        Tsdb db = Tsdb.inMemory(1000);
        db.writeBatch(List.of(
                new WritePoint("m", 0, tags("a", "1"), fields("x", 1.0)),
                new WritePoint("m", 1000, tags("a", "2"), fields("x", 2.0))));
        assertEquals(2, db.queryRaw("m", 0, 2000, Map.of()).size());
        // 第二个点类型冲突，整批都不应写入 WAL/内存
        assertThrows(ZTsdbException.class, () -> db.writeBatch(List.of(
                new WritePoint("m", 2000, tags("a", "3"), fields("x", 3.0)),
                new WritePoint("m", 3000, tags("a", "4"), fields("x", "bad")))));
        assertEquals(2, db.queryRaw("m", 0, 4000, Map.of()).size());
        db.flush();
        db.close();
        assertThrows(ZTsdbException.class, () -> db.write("m", 4000, Map.of(), fields("x", 1.0)));
        assertThrows(ZTsdbException.class, () -> db.queryRaw("m", 0, 10, Map.of()));
    }
}
