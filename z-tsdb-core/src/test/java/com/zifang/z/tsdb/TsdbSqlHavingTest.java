package com.zifang.z.tsdb;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TsdbSqlHavingTest {
    private static final long BASE = 1_700_000_040_000L; // 整分钟

    private static Tsdb fixture() {
        Tsdb db = Tsdb.inMemory();
        db.write("cpu", BASE, Map.of("host", "a"), Map.of("value", 10.0));
        db.write("cpu", BASE + 30_000, Map.of("host", "a"), Map.of("value", 20.0));
        db.write("cpu", BASE + 60_000, Map.of("host", "a"), Map.of("value", 30.0));
        db.write("cpu", BASE, Map.of("host", "b"), Map.of("value", 100.0));
        db.write("cpu", BASE + 60_000, Map.of("host", "b"), Map.of("value", 200.0));
        db.write("cpu", BASE + 120_000, Map.of("host", "c"), Map.of("value", 5.0));
        return db;
    }

    @Test
    void havingOnAliasAndAggregateFunction() {
        try (Tsdb db = fixture()) {
            // 聚合别名过滤
            SqlResult byAlias = db.querySql("SELECT host, sum(value) AS total FROM cpu GROUP BY host "
                    + "HAVING total >= 60 ORDER BY total DESC");
            assertEquals(List.of("host", "total"), byAlias.columns());
            assertEquals(2, byAlias.rowCount());
            assertEquals("b", byAlias.rows().get(0).get(0));
            assertEquals(300.0, ((Number) byAlias.rows().get(0).get(1)).doubleValue(), 1e-9);
            assertEquals("a", byAlias.rows().get(1).get(0));

            // 直接写聚合表达式（必须已出现在 SELECT 中）
            SqlResult byAgg = db.querySql("SELECT host, count(*) AS c, avg(value) AS a FROM cpu GROUP BY host "
                    + "HAVING count(*) >= 3 AND avg(value) >= 0");
            assertEquals(1, byAgg.rowCount());
            assertEquals("a", byAgg.rows().get(0).get(0));
            assertEquals(3L, ((Number) byAgg.rows().get(0).get(1)).longValue());
            assertEquals(20.0, ((Number) byAgg.rows().get(0).get(2)).doubleValue(), 1e-9);

            // 聚合函数与别名混合 + OR / NOT / 括号
            SqlResult booleanExpr = db.querySql("SELECT host, max(value) AS mx FROM cpu GROUP BY host "
                    + "HAVING (mx > 150 OR mx < 8) AND NOT host = 'zzz'");
            assertEquals(2, booleanExpr.rowCount());
            assertTrue(booleanExpr.rows().stream().anyMatch(r -> "b".equals(r.get(0))));
            assertTrue(booleanExpr.rows().stream().anyMatch(r -> "c".equals(r.get(0))));

            // 正则过滤分组标签列
            SqlResult regex = db.querySql("SELECT host, sum(value) AS s FROM cpu GROUP BY host HAVING host =~ '[ab]'");
            assertEquals(2, regex.rowCount());
        }
    }

    @Test
    void havingWithTimeBucketsLimitAndGlobalAggregate() {
        try (Tsdb db = fixture()) {
            SqlResult rows = db.querySql("SELECT time, host, sum(value) AS s FROM cpu "
                    + "GROUP BY time(1m), host HAVING s >= 30 ORDER BY time, host");
            // 桶 BASE: a=10+20=30, b=100; 桶 BASE+1m: a=30, b=200; 桶 BASE+2m: c=5(排除)
            assertEquals(4, rows.rowCount());
            assertEquals(List.of("time", "host", "s"), rows.columns());
            assertEquals(BASE, rows.rows().get(0).get(0));
            assertEquals("a", rows.rows().get(0).get(1));
            assertEquals(30.0, ((Number) rows.rows().get(0).get(2)).doubleValue(), 1e-9);
            assertEquals(BASE, rows.rows().get(1).get(0));
            assertEquals("b", rows.rows().get(1).get(1));
            assertEquals(BASE + 60_000, rows.rows().get(2).get(0));
            assertEquals("a", rows.rows().get(2).get(1));
            assertEquals("b", rows.rows().get(3).get(1));
            assertEquals(200.0, ((Number) rows.rows().get(3).get(2)).doubleValue(), 1e-9);

            // HAVING 在 LIMIT/OFFSET 之前生效
            SqlResult limited = db.querySql("SELECT host, sum(value) AS s FROM cpu GROUP BY host "
                    + "HAVING s >= 60 ORDER BY s DESC LIMIT 1 OFFSET 1");
            assertEquals(1, limited.rowCount());
            assertEquals("a", limited.rows().get(0).get(0));

            // 全局聚合（无 GROUP BY）
            SqlResult globalHit = db.querySql("SELECT sum(value) AS s, count(*) AS c FROM cpu HAVING s > 100");
            assertEquals(1, globalHit.rowCount());
            assertEquals(365.0, ((Number) globalHit.rows().get(0).get(0)).doubleValue(), 1e-9);
            assertEquals(6L, ((Number) globalHit.rows().get(0).get(1)).longValue());
            SqlResult globalMiss = db.querySql("SELECT sum(value) AS s FROM cpu HAVING s > 10000");
            assertTrue(globalMiss.isEmpty());
        }
    }

    @Test
    void havingErrorsAndWherePushdownStillWorks() {
        try (Tsdb db = fixture()) {
            // HAVING 引用未出现在 SELECT 的聚合
            ZTsdbException ex = assertThrows(ZTsdbException.class,
                    () -> db.querySql("SELECT host, sum(value) AS s FROM cpu GROUP BY host HAVING avg(value) > 1"));
            assertTrue(ex.getMessage().contains("必须出现在 SELECT"), ex.getMessage());

            // 未知列
            assertThrows(ZTsdbException.class,
                    () -> db.querySql("SELECT host, sum(value) AS s FROM cpu GROUP BY host HAVING nope > 1"));
            // 缺少比较运算符
            assertThrows(ZTsdbException.class,
                    () -> db.querySql("SELECT host, sum(value) AS s FROM cpu GROUP BY host HAVING s"));
            // 非聚合查询不能带 HAVING
            assertThrows(ZTsdbException.class,
                    () -> db.querySql("SELECT host, value FROM cpu HAVING value > 1"));

            // WHERE 仍先裁剪再做聚合与 HAVING
            SqlResult r = db.querySql("SELECT host, sum(value) AS s FROM cpu WHERE host = 'a' OR host = 'b' "
                    + "GROUP BY host HAVING s > 100 ORDER BY s");
            assertEquals(1, r.rowCount());
            assertEquals("b", r.rows().get(0).get(0));

            // 时间范围 + HAVING + 分位聚合
            SqlResult q = db.querySql("SELECT host, quantile(value, 0.5) AS p50 FROM cpu "
                    + "WHERE time >= " + BASE + " AND time < " + (BASE + 60_000) + " GROUP BY host HAVING p50 >= 50");
            assertEquals(1, q.rowCount());
            assertEquals("b", q.rows().get(0).get(0));
        }
    }
}
