package com.zifang.z.tsdb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TsdbDashboardTest {
    private static HttpResponse<String> send(HttpClient client, String method, String url, String body)
            throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(5));
        if ("POST".equals(method)) {
            b.header("Content-Type", "application/json");
            b.POST(HttpRequest.BodyPublishers.ofString(body == null ? "" : body, StandardCharsets.UTF_8));
        } else {
            b.GET();
        }
        return client.send(b.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    @Test
    void statsByMeasurementAndOverviewAndDashboard(@TempDir Path tmp) throws Exception {
        HttpClient client = HttpClient.newHttpClient();
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(tmp.resolve("data")).partitionMillis(1000).build());
             TsdbHttpServer server = TsdbHttpServer.start(db, 0)) {
            String base = "http://127.0.0.1:" + server.port();
            db.write("cpu", 100, Map.of("host", "a"), Map.of("value", 1.0, "ok", true));
            db.write("cpu", 1500, Map.of("host", "b"), Map.of("value", 2.5, "ok", true));
            db.write("cpu", 2500, Map.of("host", "a"), Map.of("value", 3.0, "ok", false));
            db.write("mem", 400, Map.of("host", "a"), Map.of("used", 128L));
            db.flush();
            db.addRollup("cpu_avg_1s", "cpu", "value", TsQuery.Agg.AVG, 1000);

            // statsByMeasurement 与全局 stats 一致
            Map<String, TsdbStats> by = db.statsByMeasurement();
            assertEquals(2, by.size());
            assertEquals(3, by.get("cpu").points());
            assertEquals(2, by.get("cpu").series());
            assertEquals(3, by.get("cpu").segments());
            assertEquals(3, by.get("cpu").partitions());
            assertEquals(1, by.get("mem").points());
            assertEquals(0, by.get("mem").walBytes());
            TsdbStats total = db.stats();
            assertEquals(4, total.points());
            assertEquals(by.get("cpu").series() + by.get("mem").series(), total.series());
            assertEquals(by.get("cpu").segments() + by.get("mem").segments(), total.segments());

            // GET /dashboard 返回内置单页 HTML
            HttpResponse<String> page = send(client, "GET", base + "/dashboard", null);
            assertEquals(200, page.statusCode());
            assertTrue(page.headers().firstValue("Content-Type").orElse("").startsWith("text/html"));
            assertTrue(page.body().contains("z-tsdb"));
            assertTrue(page.body().contains("chartThroughput"));
            assertTrue(page.body().contains("/api/v1/overview"));
            assertFalse(page.body().contains("http://cdn"));
            // 仅支持 GET
            assertEquals(405, send(client, "POST", base + "/dashboard", "{}").statusCode());

            // GET /api/v1/overview 聚合统计 / 指标 / 慢操作 / measurement 列表 / rollup
            HttpResponse<String> ovRes = send(client, "GET", base + "/api/v1/overview", null);
            assertEquals(200, ovRes.statusCode(), ovRes.body());
            Map<String, Object> ov = Json.parseObject(ovRes.body());
            assertEquals("z-tsdb", ov.get("name"));
            assertEquals(TsdbHttpServer.VERSION, ov.get("version"));
            assertEquals(1000L, ((Number) ov.get("partition_millis")).longValue());
            Map<?, ?> stats = (Map<?, ?>) ov.get("stats");
            assertEquals(4L, ((Number) stats.get("points")).longValue());
            assertEquals(2L, ((Number) stats.get("measurements")).longValue());
            assertNotNull(ov.get("metrics"));
            assertTrue(((Number) ((Map<?, ?>) ov.get("metrics")).get("writes_total")).longValue() >= 4);
            assertTrue(ov.get("slow_ops") instanceof List<?>);
            List<?> measurements = (List<?>) ov.get("measurements");
            assertEquals(2, measurements.size());
            Map<?, ?> cpu = (Map<?, ?>) measurements.get(0);
            assertEquals("cpu", cpu.get("name"));
            Map<?, ?> fields = (Map<?, ?>) cpu.get("fields");
            assertEquals("DOUBLE", fields.get("value"));
            assertEquals("BOOLEAN", fields.get("ok"));
            Map<?, ?> cpuStats = (Map<?, ?>) cpu.get("stats");
            assertEquals(3L, ((Number) cpuStats.get("points")).longValue());
            assertEquals(2L, ((Number) cpuStats.get("series")).longValue());
            assertEquals(3L, ((Number) cpuStats.get("segments")).longValue());
            List<?> rollups = (List<?>) ov.get("rollups");
            assertEquals(1, rollups.size());
            Map<?, ?> rule = (Map<?, ?>) rollups.get(0);
            assertEquals("cpu_avg_1s", rule.get("id"));
            assertEquals("AVG", rule.get("agg"));
            assertEquals(1000L, ((Number) rule.get("interval")).longValue());
            // overview 仅支持 GET
            assertEquals(405, send(client, "POST", base + "/api/v1/overview", "{}").statusCode());

            // 根路径索引暴露 dashboard 与版本
            HttpResponse<String> root = send(client, "GET", base + "/", null);
            assertEquals(200, root.statusCode(), root.body());
            Map<String, Object> info = Json.parseObject(root.body());
            assertEquals("/dashboard", info.get("dashboard"));
            assertEquals(TsdbHttpServer.VERSION, info.get("version"));
            assertTrue(((List<?>) info.get("endpoints")).contains("/api/v1/overview"));

            // SQL 结果补充 scanned_points 字段
            HttpResponse<String> sql = send(client, "POST", base + "/api/v1/sql",
                    "{\"sql\":\"SELECT host, count(*) AS cnt FROM cpu GROUP BY host ORDER BY host\"}");
            assertEquals(200, sql.statusCode(), sql.body());
            Map<String, Object> sqlMap = Json.parseObject(sql.body());
            assertEquals(2, ((List<?>) sqlMap.get("columns")).size());
            assertTrue(sqlMap.containsKey("scanned_points"));
            assertTrue(((Number) sqlMap.get("scanned_points")).longValue() >= 3);
        }
    }
}
