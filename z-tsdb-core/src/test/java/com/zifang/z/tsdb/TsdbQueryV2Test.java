package com.zifang.z.tsdb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class TsdbQueryV2Test {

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

    private static void checkClose(double expected, double actual, double delta) {
        assertEquals(expected, actual, delta);
    }

    @Test
    void extendedAggregations() {
        try (Tsdb db = Tsdb.inMemory(100_000)) {
            double[] vals = {10, 20, 30, 40, 50};
            for (int i = 0; i < vals.length; i++) {
                db.write("m", i * 1000L, tags("host", "a"), fields("v", vals[i]));
            }
            double one = 1e-9;
            checkClose(40, db.query(TsQuery.builder("m").range(0, 5000).field("v").interval(5000)
                    .agg(TsQuery.Agg.RANGE)).series().get(0).buckets().get(0).value(), one);
            checkClose(30, db.query(TsQuery.builder("m").range(0, 5000).field("v").interval(5000)
                    .agg(TsQuery.Agg.MEDIAN)).series().get(0).buckets().get(0).value(), one);
            checkClose(Math.sqrt(200.0), db.query(TsQuery.builder("m").range(0, 5000).field("v").interval(5000)
                    .agg(TsQuery.Agg.STDDEV)).series().get(0).buckets().get(0).value(), one);
            checkClose(46.0, db.query(TsQuery.builder("m").range(0, 5000).field("v").interval(5000)
                    .quantile(0.9)).series().get(0).buckets().get(0).value(), one);
            checkClose(20.0, db.query(TsQuery.builder("m").range(0, 5000).field("v").interval(5000)
                    .quantile(0.25)).series().get(0).buckets().get(0).value(), one);
            // 分位数参数校验
            assertThrows(ZTsdbException.class, () -> TsQuery.builder("m").quantile(1.5));

            // 计数器：100 -> 130 -> 10(重置) -> 40 -> 70，总增量 30 + 10 + 30 + 30 = 100，跨度 4s
            double[] counters = {100, 130, 10, 40, 70};
            for (int i = 0; i < counters.length; i++) {
                db.write("c", i * 1000L, tags(), fields("total", counters[i]));
            }
            checkClose(100.0, db.query(TsQuery.builder("c").range(0, 5000).field("total").interval(5000)
                    .agg(TsQuery.Agg.INCREASE)).series().get(0).buckets().get(0).value(), one);
            checkClose(25.0, db.query(TsQuery.builder("c").range(0, 5000).field("total").interval(5000)
                    .agg(TsQuery.Agg.RATE)).series().get(0).buckets().get(0).value(), one);
            checkClose(-7.5, db.query(TsQuery.builder("c").range(0, 5000).field("total").interval(5000)
                    .agg(TsQuery.Agg.DERIVATIVE)).series().get(0).buckets().get(0).value(), one);
            // 单点 RATE / DERIVATIVE 为 0
            checkClose(0.0, db.query(TsQuery.builder("c").range(0, 1000).field("total").interval(1000)
                    .agg(TsQuery.Agg.RATE)).series().get(0).buckets().get(0).value(), one);
            checkClose(0.0, db.query(TsQuery.builder("c").range(0, 1000).field("total").interval(1000)
                    .agg(TsQuery.Agg.DERIVATIVE)).series().get(0).buckets().get(0).value(), one);
        }
    }

    @Test
    void fillPoliciesOffsetAndSkipLimit() {
        try (Tsdb db = Tsdb.inMemory(100_000)) {
            db.write("m", 0, tags("host", "a"), fields("v", 10.0));
            db.write("m", 3000, tags("host", "a"), fields("v", 40.0));

            TsResult zero = db.query(TsQuery.builder("m").range(0, 6000).field("v").interval(1000)
                    .agg(TsQuery.Agg.AVG).fill(Fill.ZERO));
            List<TsResult.Bucket> zb = zero.series().get(0).buckets();
            assertEquals(6, zb.size());
            assertEquals(List.of(10.0, 0.0, 0.0, 40.0, 0.0, 0.0), zb.stream().map(TsResult.Bucket::value).toList());
            assertEquals(0, zb.get(1).count());
            assertFalse(zb.get(1).isNull());

            TsResult prev = db.query(TsQuery.builder("m").range(0, 6000).field("v").interval(1000)
                    .agg(TsQuery.Agg.AVG).fill(Fill.PREVIOUS));
            assertEquals(List.of(10.0, 10.0, 10.0, 40.0, 40.0, 40.0),
                    prev.series().get(0).buckets().stream().map(TsResult.Bucket::value).toList());

            TsResult linear = db.query(TsQuery.builder("m").range(0, 6000).field("v").interval(1000)
                    .agg(TsQuery.Agg.AVG).fill(Fill.LINEAR));
            List<TsResult.Bucket> lb = linear.series().get(0).buckets();
            assertEquals(6, lb.size());
            checkClose(10.0, lb.get(0).value(), 1e-9);
            checkClose(20.0, lb.get(1).value(), 1e-9);
            checkClose(30.0, lb.get(2).value(), 1e-9);
            checkClose(40.0, lb.get(3).value(), 1e-9);
            assertTrue(lb.get(4).isNull());
            assertTrue(lb.get(5).isNull());
            assertTrue(Double.isNaN(lb.get(4).value()));

            TsResult nullable = db.query(TsQuery.builder("m").range(0, 6000).field("v").interval(1000)
                    .agg(TsQuery.Agg.AVG).fill(Fill.NULL));
            assertEquals(6, nullable.series().get(0).buckets().size());
            assertTrue(nullable.series().get(0).buckets().get(1).isNull());
            assertFalse(nullable.series().get(0).buckets().get(0).isNull());

            // fill 必须有限时间范围 + interval
            assertThrows(ZTsdbException.class, () -> db.query(TsQuery.builder("m").field("v").agg(TsQuery.Agg.AVG).fill(Fill.ZERO)));
            assertThrows(ZTsdbException.class, () -> db.query(TsQuery.builder("m").range(0, 6000).field("v")
                    .fill(Fill.ZERO).agg(TsQuery.Agg.AVG)));

            // 时间对齐偏移：offset=500 时 [500,1500) -> bucket 500
            try (Tsdb db2 = Tsdb.inMemory(100_000)) {
                db2.write("x", 500, tags(), fields("v", 1.0));
                db2.write("x", 1500, tags(), fields("v", 1.0));
                db2.write("x", 2500, tags(), fields("v", 1.0));
                TsResult off = db2.query(TsQuery.builder("x").range(0, 3000).field("v").interval(1000)
                        .timeOffset(500).agg(TsQuery.Agg.COUNT));
                assertEquals(List.of(500L, 1500L, 2500L),
                        off.series().get(0).buckets().stream().map(TsResult.Bucket::timestamp).toList());
                assertEquals(List.of(1.0, 1.0, 1.0), off.series().get(0).buckets().stream().map(TsResult.Bucket::value).toList());
            }

            // skip / limit 按桶切片
            try (Tsdb db3 = Tsdb.inMemory(100_000)) {
                for (int i = 0; i < 6; i++) db3.write("s", i * 1000L, tags(), fields("v", (double) i));
                TsResult sliced = db3.query(TsQuery.builder("s").range(0, 6000).field("v").interval(1000)
                        .agg(TsQuery.Agg.AVG).skip(2).limit(3));
                assertEquals(List.of(2000L, 3000L, 4000L),
                        sliced.series().get(0).buckets().stream().map(TsResult.Bucket::timestamp).toList());
            }
        }
    }

    @Test
    void tagMatchersFieldMatchersAndGrouping() {
        try (Tsdb db = Tsdb.inMemory(100_000)) {
            db.write("http", 1000, tags("host", "web-1", "env", "prod", "region", "cn"),
                    fields("latency", 10.0, "status", 200L));
            db.write("http", 2000, tags("host", "web-2", "env", "prod", "region", "cn"),
                    fields("latency", 25.0, "status", 500L));
            db.write("http", 3000, tags("host", "web-1", "env", "dev", "region", "us"),
                    fields("latency", 50.0, "status", 200L));
            db.write("http", 4000, tags("host", "db-1", "env", "prod"),
                    fields("latency", 5.0, "status", 200L));

            assertEquals(2, db.queryRaw(RawQuery.builder("http").range(0, 10_000)
                    .where(TagMatcher.neq("host", "web-1")).build()).size());
            assertEquals(3, db.queryRaw(RawQuery.builder("http").range(0, 10_000)
                    .where(TagMatcher.regex("host", "web-.*")).build()).size());
            assertEquals(1, db.queryRaw(RawQuery.builder("http").range(0, 10_000)
                    .where(TagMatcher.notRegex("host", "web-.*")).build()).size());
            assertEquals(3, db.queryRaw(RawQuery.builder("http").range(0, 10_000)
                    .where(TagMatcher.in("host", "web-1", "db-1")).build()).size());
            assertEquals(3, db.queryRaw(RawQuery.builder("http").range(0, 10_000)
                    .where(TagMatcher.exists("region")).build()).size());
            assertEquals(1, db.queryRaw(RawQuery.builder("http").range(0, 10_000)
                    .where(TagMatcher.notExists("region")).build()).size());
            // 等值匹配器仍然走标签倒排索引裁剪 + 其他匹配器叠加（prod 下 host 以 -1 结尾：web-1、db-1）
            assertEquals(2, db.queryRaw(RawQuery.builder("http").range(0, 10_000)
                    .tag("env", "prod").where(TagMatcher.regex("host", ".*-1")).build()).size());
            assertThrows(ZTsdbException.class, () -> TagMatcher.regex("host", "["));

            // 字段谓词：status > 200
            List<RawPoint> slow = db.queryRaw(RawQuery.builder("http").range(0, 10_000)
                    .filter(FieldMatcher.gt("status", 200)).build());
            assertEquals(1, slow.size());
            assertEquals(500L, slow.get(0).field("status"));
            // 字段谓词 + 标签匹配同时生效：env=prod 且 latency >= 10
            List<RawPoint> prod = db.queryRaw(RawQuery.builder("http").range(0, 10_000).tag("env", "prod")
                    .filter(FieldMatcher.gte("latency", 10)).build());
            assertEquals(2, prod.size());
            // 聚合前过滤：latency >= 20 的最小值 = 25
            TsResult min = db.query(TsQuery.builder("http").range(0, 10_000).field("latency")
                    .agg(TsQuery.Agg.MIN).filter(FieldMatcher.gte("latency", 20)));
            checkClose(25.0, min.series().get(0).buckets().get(0).value(), 1e-9);
            // 聚合查询里的标签匹配器：非 prod 的最小 latency = 50
            TsResult dev = db.query(TsQuery.builder("http").range(0, 10_000).field("latency")
                    .agg(TsQuery.Agg.MIN).where(TagMatcher.neq("env", "prod")));
            checkClose(50.0, dev.series().get(0).buckets().get(0).value(), 1e-9);
            // 字符串字段等值过滤
            List<RawPoint> devOnly = db.queryRaw(RawQuery.builder("http").range(0, 10_000)
                    .filter(FieldMatcher.eq("status", 200L)).build());
            assertEquals(3, devOnly.size());

            // groupBy 缺失标签归入空串分组；共 "" / cn / us 三组
            TsResult grouped = db.query(TsQuery.builder("http").range(0, 10_000).field("latency")
                    .agg(TsQuery.Agg.COUNT).groupBy("region"));
            assertEquals(3, grouped.series().size());
            assertEquals("", grouped.series().get(0).tags().get("region"));
            assertEquals(1.0, grouped.series().get(0).buckets().get(0).value(), 1e-9);
            assertEquals("cn", grouped.series().get(1).tags().get("region"));
            assertEquals(2.0, grouped.series().get(1).buckets().get(0).value(), 1e-9);
            assertEquals("us", grouped.series().get(2).tags().get("region"));
            assertEquals(1.0, grouped.series().get(2).buckets().get(0).value(), 1e-9);
        }
    }

    @Test
    void rawQueryOrderLimitOffsetAndPredicate() {
        try (Tsdb db = Tsdb.inMemory(100_000)) {
            for (int i = 0; i < 4; i++) db.write("m", (i + 1) * 1000L, tags("k", "v"), fields("x", (double) (i + 1) * 10));
            List<RawPoint> desc = db.queryRaw(RawQuery.builder("m").range(0, 10_000).descending().build());
            assertEquals(List.of(4000L, 3000L, 2000L, 1000L), desc.stream().map(RawPoint::timestamp).toList());

            List<RawPoint> page = db.queryRaw(RawQuery.builder("m").range(0, 10_000).offset(1).limit(2).build());
            assertEquals(List.of(2000L, 3000L), page.stream().map(RawPoint::timestamp).toList());

            List<RawPoint> pred = db.queryRaw(RawQuery.builder("m").range(0, 10_000)
                    .wherePoint(p -> ((Number) p.field("x")).doubleValue() > 20).build());
            assertEquals(List.of(3000L, 4000L), pred.stream().map(RawPoint::timestamp).toList());

            List<RawPoint> overload = db.queryRaw("m", 0, 10_000, Map.of("k", "v"),
                    p -> ((Number) p.field("x")).doubleValue() <= 20);
            assertEquals(2, overload.size());
            assertTrue(db.queryRaw(RawQuery.builder("m").range(0, 10_000).offset(10).build()).isEmpty());
        }
    }

    @Test
    void dedupeLastWriteWinsWithinMemoryBatchAndAcrossFlush() {
        try (Tsdb db = Tsdb.inMemory(1000)) {
            db.write("m", 1000, tags("a", "1", "b", "2"), fields("v", 1.0));
            db.write("m", 1000, tags("b", "2", "a", "1"), fields("v", 2.0));
            List<RawPoint> pts = db.queryRaw("m", 0, 10_000, Map.of());
            assertEquals(1, pts.size());
            assertEquals(2.0, ((Number) pts.get(0).field("v")).doubleValue(), 1e-9);
            assertEquals(1, db.count("m", 0, 10_000, Map.of()));
            assertEquals(1L, db.metricsSnapshot().get("points_deduped_total"));

            db.writeBatch(List.of(
                    new WritePoint("m", 2000, tags("a", "1"), fields("v", 5.0)),
                    new WritePoint("m", 2000, tags("a", "1"), fields("v", 9.0))));
            List<RawPoint> afterBatch = db.queryRaw("m", 0, 10_000, Map.of());
            assertEquals(2, afterBatch.size());
            assertEquals(9.0, ((Number) afterBatch.get(1).field("v")).doubleValue(), 1e-9);
            assertEquals(2L, db.metricsSnapshot().get("points_deduped_total"));

            // 不同序列同一时间戳互不覆盖
            db.write("m", 1000, tags("a", "other"), fields("v", 100.0));
            assertEquals(3, db.count("m", 0, 10_000, Map.of()));
        }
    }

    @Test
    void dedupeAcrossFlushAndReopen(@TempDir Path dir) {
        try (Tsdb db = Tsdb.open(dir, 1000)) {
            db.write("m", 1000, tags("h", "a"), fields("v", 1.0));
            db.write("m", 2000, tags("h", "a"), fields("v", 2.0));
            db.flush();
            // 段里已有 (h=a,1000)=1.0，再写同点覆盖
            db.write("m", 1000, tags("h", "a"), fields("v", 9.0));
            List<RawPoint> now = db.queryRaw("m", 0, 10_000, Map.of());
            assertEquals(2, now.size());
            assertEquals(9.0, ((Number) now.get(0).field("v")).doubleValue(), 1e-9);
            assertEquals(2.0, ((Number) now.get(1).field("v")).doubleValue(), 1e-9);
        }
        try (Tsdb db = Tsdb.open(dir)) {
            List<RawPoint> pts = db.queryRaw("m", 0, 10_000, Map.of());
            assertEquals(2, pts.size());
            assertEquals(9.0, ((Number) pts.get(0).field("v")).doubleValue(), 1e-9);
            assertEquals(2.0, ((Number) pts.get(1).field("v")).doubleValue(), 1e-9);
        }
    }

    @Test
    void seriesStatsAndDeleteSeries(@TempDir Path dir) {
        try (Tsdb db = Tsdb.open(dir, 1000)) {
            for (int i = 0; i < 2; i++) {
                db.write("cpu", i * 1000L, tags("host", "a"), fields("v", 1.0));
                db.write("cpu", i * 1000L + 500, tags("host", "b"), fields("v", 2.0));
            }
            db.write("mem", 0, tags("host", "a"), fields("used", 10L));
            assertEquals(2, db.seriesCount("cpu"));
            assertEquals(2, db.series("cpu").size());
            List<Map<String, String>> seriesList = new ArrayList<>(db.series("cpu"));
            assertEquals(Map.of("host", "a"), seriesList.get(0));
            assertEquals(Map.of("host", "b"), seriesList.get(1));
            assertTrue(db.series("missing").isEmpty());

            TsdbStats s = db.stats();
            assertEquals(2, s.measurements());
            assertEquals(3, s.series());
            assertEquals(5, s.points());
            assertEquals(5, s.memoryPoints());
            assertEquals(0, s.diskPoints());
            assertEquals(0, s.minTimestamp());
            assertEquals(1500, s.maxTimestamp());
            assertTrue(s.walBytes() > 0);

            db.flush();
            TsdbStats flushed = db.stats();
            assertEquals(5, flushed.points());
            assertEquals(0, flushed.memoryPoints());
            assertEquals(5, flushed.diskPoints());
            assertEquals(3, flushed.segments());
            assertTrue(flushed.segmentBytes() > 0);

            db.deleteSeries("cpu", tags("host", "a"));
            assertEquals(1, db.seriesCount("cpu"));
            assertEquals(2, db.count("cpu", 0, 10_000, Map.of()));
            assertEquals(2, db.count("cpu", 0, 10_000, Map.of("host", "b")));
            assertEquals(List.of("b"), new ArrayList<>(db.tagValues("cpu", "host")));
        }
        try (Tsdb db = Tsdb.open(dir)) {
            assertEquals(1, db.seriesCount("cpu"));
            assertEquals(2, db.count("cpu", 0, 10_000, Map.of()));
            assertEquals(1, db.count("mem", 0, 10_000, Map.of()));
        }
    }
}
