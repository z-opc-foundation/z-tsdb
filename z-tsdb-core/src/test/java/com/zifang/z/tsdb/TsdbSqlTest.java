package com.zifang.z.tsdb;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TsdbSqlTest {
    private static final long BASE = 1_700_000_040_000L; // 整分钟

    private static Tsdb fixture() {
        Tsdb db = Tsdb.inMemory();
        db.write("cpu", BASE, Map.of("host", "a"), Map.of("value", 10.0));
        db.write("cpu", BASE + 30_000, Map.of("host", "a"), Map.of("value", 20.0));
        db.write("cpu", BASE + 60_000, Map.of("host", "a"), Map.of("value", 30.0));
        db.write("cpu", BASE, Map.of("host", "b"), Map.of("value", 100.0));
        db.write("cpu", BASE + 60_000, Map.of("host", "b"), Map.of("value", 200.0, "msg", "disk error critical"));
        return db;
    }

    @Test
    void selectRawWhereOrderLimit() {
        try (Tsdb db = fixture()) {
            SqlResult r = db.querySql("SELECT * FROM cpu WHERE time >= " + BASE + " AND time < " + (BASE + 60_000)
                    + " ORDER BY time DESC");
            assertEquals(List.of("time", "host", "msg", "value"), r.columns());
            assertEquals(3, r.rowCount());
            assertEquals(BASE + 30_000, r.rows().get(0).get(0));
            assertEquals(BASE, r.rows().get(2).get(0));

            SqlResult r2 = db.querySql("SELECT host, value FROM cpu WHERE host IN ('a','b') AND value > 15 "
                    + "ORDER BY value DESC LIMIT 2");
            assertEquals(List.of("time", "host", "value"), r2.columns());
            assertEquals(2, r2.rowCount());
            assertEquals("b", r2.rows().get(0).get(1));
            assertEquals(200.0, ((Number) r2.rows().get(0).get(2)).doubleValue(), 1e-9);
            assertEquals(100.0, ((Number) r2.rows().get(1).get(2)).doubleValue(), 1e-9);

            SqlResult r3 = db.querySql("SELECT value AS v FROM cpu WHERE host = 'a' AND time >= " + BASE
                    + " ORDER BY v DESC LIMIT 1");
            assertEquals(List.of("time", "v"), r3.columns());
            assertEquals(1, r3.rowCount());
            assertEquals(30.0, ((Number) r3.rows().get(0).get(1)).doubleValue(), 1e-9);

            SqlResult r4 = db.querySql("SELECT host FROM cpu WHERE host =~ 'a'");
            assertEquals(3, r4.rowCount());
            assertTrue(r4.rows().stream().allMatch(row -> "a".equals(row.get(1))));

            SqlResult r5 = db.querySql("SELECT host FROM cpu WHERE host != 'a'");
            assertEquals(2, r5.rowCount());

            SqlResult r6 = db.querySql("SELECT host, value FROM cpu WHERE time BETWEEN " + BASE + " AND " + BASE);
            assertEquals(2, r6.rowCount());

            SqlResult r7 = db.querySql("SELECT * FROM cpu LIMIT 2 OFFSET 2");
            assertEquals(2, r7.rowCount());
            assertEquals(BASE + 30_000, r7.rows().get(0).get(0));

            // 不存在的 measurement 不报错，返回空
            SqlResult empty = db.querySql("SELECT * FROM missing");
            assertTrue(empty.isEmpty());
        }
    }

    @Test
    void selectTimeLiteralAndNow() {
        try (Tsdb db = fixture()) {
            String from = Instant.ofEpochMilli(BASE).toString();
            String to = Instant.ofEpochMilli(BASE + 60_000).toString();
            SqlResult r = db.querySql("SELECT * FROM cpu WHERE time >= '" + from + "' AND time < '" + to + "'");
            assertEquals(3, r.rowCount());
            long now = System.currentTimeMillis();
            db.write("live", now, Map.of(), Map.of("v", 1.0));
            db.write("live", now - 3_600_000, Map.of(), Map.of("v", 2.0));
            SqlResult live = db.querySql("SELECT * FROM live WHERE time >= now() - 5m");
            assertEquals(1, live.rowCount());
            assertEquals(now, live.rows().get(0).get(0));
        }
    }

    @Test
    void matchAndBooleanOperators() {
        try (Tsdb db = fixture()) {
            SqlResult r = db.querySql("SELECT host, value FROM cpu WHERE MATCH(msg, 'critical disk')");
            assertEquals(1, r.rowCount());
            assertEquals("b", r.rows().get(0).get(1));
            SqlResult r2 = db.querySql("SELECT host FROM cpu WHERE host = 'b' OR host = 'a' AND value > 150");
            assertEquals(2, r2.rowCount());
            SqlResult r3 = db.querySql("SELECT host FROM cpu WHERE NOT (host = 'a')");
            assertEquals(2, r3.rowCount());
            SqlResult r4 = db.querySql("SELECT host FROM cpu WHERE msg IS NULL");
            assertEquals(4, r4.rowCount());
        }
    }

    @Test
    void aggregateGroupByTimeAndTag() {
        try (Tsdb db = fixture()) {
            SqlResult r = db.querySql("SELECT avg(value) AS avg_v, count(*) AS c, max(value) AS mx FROM cpu "
                    + "GROUP BY time(1m)");
            assertEquals(List.of("time", "avg_v", "c", "mx"), r.columns());
            assertEquals(2, r.rowCount());
            assertEquals(BASE, r.rows().get(0).get(0));
            assertEquals(130.0 / 3.0, ((Number) r.rows().get(0).get(1)).doubleValue(), 1e-9);
            assertEquals(3L, ((Number) r.rows().get(0).get(2)).longValue());
            assertEquals(100.0, ((Number) r.rows().get(0).get(3)).doubleValue(), 1e-9);
            assertEquals(BASE + 60_000, r.rows().get(1).get(0));
            assertEquals(115.0, ((Number) r.rows().get(1).get(1)).doubleValue(), 1e-9);
            assertEquals(2L, ((Number) r.rows().get(1).get(2)).longValue());

            SqlResult byHost = db.querySql("SELECT host, sum(value) AS s, max(value) AS mx FROM cpu GROUP BY host "
                    + "ORDER BY s DESC");
            assertEquals(List.of("host", "s", "mx"), byHost.columns());
            assertEquals(2, byHost.rowCount());
            assertEquals("b", byHost.rows().get(0).get(0));
            assertEquals(300.0, ((Number) byHost.rows().get(0).get(1)).doubleValue(), 1e-9);
            assertEquals("a", byHost.rows().get(1).get(0));
            assertEquals(60.0, ((Number) byHost.rows().get(1).get(1)).doubleValue(), 1e-9);

            SqlResult combined = db.querySql("SELECT host, min(value) AS mn, count(value) AS cv FROM cpu "
                    + "WHERE host = 'a' GROUP BY time(1m), host");
            assertEquals(List.of("time", "host", "mn", "cv"), combined.columns());
            assertEquals(2, combined.rowCount());
            assertEquals(10.0, ((Number) combined.rows().get(0).get(2)).doubleValue(), 1e-9);
            assertEquals(2L, ((Number) combined.rows().get(0).get(3)).longValue());
            assertEquals(30.0, ((Number) combined.rows().get(1).get(2)).doubleValue(), 1e-9);
            assertEquals(1L, ((Number) combined.rows().get(1).get(3)).longValue());

            SqlResult global = db.querySql("SELECT count(*) AS c, sum(value) AS s, quantile(value, 0.5) AS p50 FROM cpu");
            assertEquals(List.of("c", "s", "p50"), global.columns());
            assertEquals(1, global.rowCount());
            assertEquals(5L, ((Number) global.rows().get(0).get(0)).longValue());
            assertEquals(360.0, ((Number) global.rows().get(0).get(1)).doubleValue(), 1e-9);
            assertEquals(30.0, ((Number) global.rows().get(0).get(2)).doubleValue(), 1e-9);

            SqlResult gt = db.querySql("SELECT host, value FROM cpu WHERE host = 'b' AND value >= 200");
            assertFalse(gt.isEmpty());
            assertEquals(200.0, ((Number) gt.rows().get(0).get(2)).doubleValue(), 1e-9);

            SqlResult bucketWhere = db.querySql("SELECT count(*) AS c FROM cpu WHERE time >= " + (BASE + 60_000)
                    + " GROUP BY time(1m)");
            assertEquals(1, bucketWhere.rowCount());
            assertEquals(2L, ((Number) bucketWhere.rows().get(0).get(1)).longValue());

            SqlResult rowMaps = db.querySql("SELECT host FROM cpu WHERE host='b'");
            List<Map<String, Object>> maps = rowMaps.rowMaps();
            assertEquals("b", maps.get(0).get("host"));
        }
    }

    @Test
    void sqlErrors() {
        try (Tsdb db = fixture()) {
            assertThrows(ZTsdbException.class, () -> db.querySql(""));
            assertThrows(ZTsdbException.class, () -> db.querySql("SELEC * FROM cpu"));
            assertThrows(ZTsdbException.class, () -> db.querySql("SELECT * FROM"));
            assertThrows(ZTsdbException.class, () -> db.querySql("SELECT avg(msg) FROM cpu"));
            assertThrows(ZTsdbException.class, () -> db.querySql("SELECT avg(nope) FROM cpu"));
            assertThrows(ZTsdbException.class, () -> db.querySql("SELECT * FROM cpu WHERE time >"));
            assertThrows(ZTsdbException.class, () -> db.querySql("SELECT * FROM cpu ORDER BY nope"));
            assertThrows(ZTsdbException.class, () -> db.querySql("SELECT * FROM cpu LIMIT -1"));
            SqlResult semicolon = db.querySql("SELECT host FROM cpu WHERE host='a' LIMIT 1;");
            assertEquals(1, semicolon.rowCount());
            assertTrue(semicolon.scannedPoints() >= 1);
        }
    }
}
