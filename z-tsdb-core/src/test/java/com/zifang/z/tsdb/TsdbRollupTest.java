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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TsdbRollupTest {
    private static final long BASE = 1_700_000_040_000L; // 整分钟 60000 对齐

    private static RawPoint find(List<RawPoint> pts, long ts, String host) {
        return pts.stream().filter(p -> p.timestamp() == ts && host.equals(p.tags().get("host")))
                .findFirst().orElse(null);
    }

    @Test
    void persistentRollupWatermarkAndAggregation(@TempDir Path dir) {
        try (Tsdb db = Tsdb.open(dir)) {
            db.write("cpu", BASE + 1000, Map.of("host", "a"), Map.of("value", 10.0));
            db.write("cpu", BASE + 20_000, Map.of("host", "a"), Map.of("value", 20.0));
            db.write("cpu", BASE + 3000, Map.of("host", "b"), Map.of("value", 100.0));
            db.write("cpu", BASE + 65_000, Map.of("host", "a"), Map.of("value", 30.0));
            db.addRollup("avg_1m", "cpu", "value", TsQuery.Agg.AVG, 60_000);
            db.addRollup("cnt_1m", "cpu", "cpu_cnt_1m", "value", TsQuery.Agg.COUNT, 60_000);
            assertEquals(2, db.rollupRules().size());
            assertThrows(ZTsdbException.class, () -> db.addRollup("avg_1m", "cpu", "value", TsQuery.Agg.AVG, 60_000));

            // 只处理完整桶：upto=BASE+120000 → 桶 [BASE, BASE+60000) 与 [BASE+60000, BASE+120000)
            int written = db.runRollups(BASE + 120_000);
            assertEquals(6, written);
            List<RawPoint> avg = db.queryRaw("cpu_rollup_60000ms", Long.MIN_VALUE, Long.MAX_VALUE, Map.of());
            assertEquals(3, avg.size());
            assertEquals(15.0, ((Number) find(avg, BASE, "a").field("value")).doubleValue(), 1e-9);
            assertEquals(100.0, ((Number) find(avg, BASE, "b").field("value")).doubleValue(), 1e-9);
            assertEquals(30.0, ((Number) find(avg, BASE + 60_000, "a").field("value")).doubleValue(), 1e-9);
            List<RawPoint> cnt = db.queryRaw("cpu_cnt_1m", Long.MIN_VALUE, Long.MAX_VALUE, Map.of());
            assertEquals(3, cnt.size());
            assertEquals(2L, find(cnt, BASE, "a").field("value"));
            assertEquals(1L, find(cnt, BASE, "b").field("value"));
            assertEquals(1L, find(cnt, BASE + 60_000, "a").field("value"));
            assertEquals(BASE + 120_000, db.rollupRule("avg_1m").orElseThrow().watermark());

            // 重复运行不重复产出
            assertEquals(0, db.runRollups(BASE + 120_000));
            assertEquals(0, db.runRollup("avg_1m", BASE + 60_000));

            // 新数据进入下一桶，继续增量运行
            db.write("cpu", BASE + 125_000, Map.of("host", "a"), Map.of("value", 50.0));
            assertEquals(2, db.runRollups(BASE + 180_000));
            avg = db.queryRaw("cpu_rollup_60000ms", Long.MIN_VALUE, Long.MAX_VALUE, Map.of());
            assertEquals(4, avg.size());
            assertEquals(50.0, ((Number) find(avg, BASE + 120_000, "a").field("value")).doubleValue(), 1e-9);
            assertEquals(BASE + 180_000, db.rollupRule("avg_1m").orElseThrow().watermark());
        }
        assertTrue(Files.exists(dir.resolve("rollups.json")));

        // 重开后规则、watermark、目标数据都在
        try (Tsdb db = Tsdb.open(dir)) {
            assertEquals(2, db.rollupRules().size());
            assertEquals(BASE + 180_000, db.rollupRule("avg_1m").orElseThrow().watermark());
            List<RawPoint> avg = db.queryRaw("cpu_rollup_60000ms", Long.MIN_VALUE, Long.MAX_VALUE, Map.of());
            assertEquals(4, avg.size());
            List<RawPoint> cnt = db.queryRaw("cpu_cnt_1m", Long.MIN_VALUE, Long.MAX_VALUE, Map.of());
            assertEquals(4, cnt.size());
            assertEquals(0, db.runRollups(BASE + 180_000));

            db.write("cpu", BASE + 185_000, Map.of("host", "a"), Map.of("value", 60.0));
            assertEquals(2, db.runRollups(BASE + 240_000));
            assertEquals(5, db.queryRaw("cpu_rollup_60000ms", Long.MIN_VALUE, Long.MAX_VALUE, Map.of()).size());

            // 删除规则并持久化
            assertTrue(db.removeRollup("cnt_1m"));
            assertFalse(db.removeRollup("cnt_1m"));
            assertThrows(ZTsdbException.class, () -> db.runRollup("cnt_1m", BASE + 300_000));
        }
        try (Tsdb db = Tsdb.open(dir)) {
            assertEquals(1, db.rollupRules().size());
            assertEquals("avg_1m", db.rollupRules().get(0).id());
            assertTrue(db.rollupRule("cnt_1m").isEmpty());
        }
    }

    @Test
    void rollupCountAndZeroDataAdvance(@TempDir Path dir) {
        try (Tsdb db = Tsdb.open(dir)) {
            db.addRollup("cnt", "requests", "req_cnt_1m", "latency", TsQuery.Agg.COUNT, 60_000);
            // 源 measurement 不存在：仍推进 watermark
            assertEquals(0, db.runRollups(BASE + 60_000));
            assertEquals(BASE + 60_000, db.rollupRule("cnt").orElseThrow().watermark());
            db.write("requests", BASE + 70_000, Map.of("svc", "api"), Map.of("latency", 5.0));
            db.write("requests", BASE + 80_000, Map.of("svc", "api"), Map.of("latency", 7.0, "ok", true));
            assertEquals(1, db.runRollups(BASE + 120_000));
            List<RawPoint> out = db.queryRaw("req_cnt_1m", Long.MIN_VALUE, Long.MAX_VALUE, Map.of());
            assertEquals(1, out.size());
            assertEquals(BASE + 60_000, out.get(0).timestamp());
            assertEquals(2L, out.get(0).field("latency"));
            assertNotNull(out.get(0).tags().get("svc"));
        }
    }

    @Test
    void backgroundMaintenanceAutoRollup(@TempDir Path dir) throws Exception {
        long now = System.currentTimeMillis();
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(dir)
                .partitionMillis(1000)
                .backgroundCompactionMillis(80)
                .backgroundRollup(true)
                .build())) {
            db.write("cpu", now - 2000, Map.of("host", "a"), Map.of("value", 1.0));
            db.write("cpu", now - 1000, Map.of("host", "a"), Map.of("value", 3.0));
            db.addRollup("auto_avg_1s", "cpu", "value", TsQuery.Agg.AVG, 1000);
            long deadline = System.currentTimeMillis() + 5000;
            boolean advanced = false;
            while (System.currentTimeMillis() < deadline) {
                if (db.rollupRule("auto_avg_1s").orElseThrow().watermark() > 0) {
                    advanced = true;
                    break;
                }
                Thread.sleep(50);
            }
            assertTrue(advanced, "后台维护应自动推进 rollup watermark");
            List<RawPoint> pts = db.queryRaw("cpu_rollup_1000ms", Long.MIN_VALUE, Long.MAX_VALUE, Map.of());
            assertEquals(2, pts.size());
            Object bg = db.metricsSnapshot().get("background_compactions_total");
            assertTrue(bg instanceof Number && ((Number) bg).longValue() > 0);
        }
        // 自动 rollup 的 watermark 已持久化，重开后不会重复产出
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(dir)
                .partitionMillis(1000)
                .backgroundCompactionMillis(80)
                .backgroundRollup(true)
                .build())) {
            assertEquals(2, db.queryRaw("cpu_rollup_1000ms", Long.MIN_VALUE, Long.MAX_VALUE, Map.of()).size());
            assertTrue(db.rollupRule("auto_avg_1s").orElseThrow().watermark() > 0);
        }
    }
}
