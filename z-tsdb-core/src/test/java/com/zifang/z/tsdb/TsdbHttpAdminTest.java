package com.zifang.z.tsdb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TsdbHttpAdminTest {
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
    void adminEndpointsSeriesTagsRollupDeleteCompactSnapshot(@TempDir Path tmp) throws Exception {
        HttpClient client = HttpClient.newHttpClient();
        Path snapDir = tmp.resolve("snap");
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(tmp.resolve("data")).partitionMillis(1000).build());
             TsdbHttpServer server = TsdbHttpServer.start(db, 0)) {
            String base = "http://127.0.0.1:" + server.port();
            db.write("cpu", 100, Map.of("host", "a", "env", "prod"), Map.of("v", 1.0));
            db.write("cpu", 1500, Map.of("host", "a", "env", "prod"), Map.of("v", 2.0));
            db.write("cpu", 2500, Map.of("host", "b", "env", "dev"), Map.of("v", 3.0));
            db.addRollup("r1", "cpu", "v", TsQuery.Agg.AVG, 1000);

            // GET /api/v1/series（含中文 measurement URL 解码）
            HttpResponse<String> series = send(client, "GET", base + "/api/v1/series?measurement=cpu", null);
            assertEquals(200, series.statusCode(), series.body());
            Map<String, Object> sm = Json.parseObject(series.body());
            assertEquals(2L, ((Number) sm.get("count")).longValue());
            assertTrue(series.body().contains("\"host\"") && series.body().contains("\"prod\""));

            db.write("温度", 500, Map.of("房间", "客厅"), Map.of("c", 22.0));
            String enc = URLEncoder.encode("温度", StandardCharsets.UTF_8);
            HttpResponse<String> zh = send(client, "GET", base + "/api/v1/series?measurement=" + enc, null);
            assertEquals(200, zh.statusCode(), zh.body());
            assertEquals(1L, ((Number) Json.parseObject(zh.body()).get("count")).longValue());
            assertTrue(zh.body().contains("客厅"));

            // GET /api/v1/tags
            HttpResponse<String> tags = send(client, "GET", base + "/api/v1/tags?measurement=cpu", null);
            assertEquals(200, tags.statusCode(), tags.body());
            Map<String, Object> tm = Json.parseObject(tags.body());
            assertEquals(List.of("env", "host"), tm.get("keys"));
            Map<?, ?> vals = (Map<?, ?>) tm.get("values");
            assertEquals(List.of("dev", "prod"), vals.get("env"));
            assertEquals(List.of("a", "b"), vals.get("host"));

            // GET /api/v1/rollups + POST /api/v1/rollup
            HttpResponse<String> rules = send(client, "GET", base + "/api/v1/rollups", null);
            assertEquals(200, rules.statusCode(), rules.body());
            List<?> ruleList = (List<?>) Json.parseObject(rules.body()).get("rules");
            assertEquals(1, ruleList.size());
            assertEquals("r1", ((Map<?, ?>) ruleList.get(0)).get("id"));

            HttpResponse<String> run = send(client, "POST", base + "/api/v1/rollup", "{\"id\":\"r1\",\"upto\":3000}");
            assertEquals(200, run.statusCode(), run.body());
            assertEquals(3L, ((Number) Json.parseObject(run.body()).get("produced")).longValue());
            assertEquals(3, db.queryRaw("cpu_rollup_1000ms", 0, 10_000, Map.of()).size());
            // 重复触发不重复产出
            HttpResponse<String> again = send(client, "POST", base + "/api/v1/rollup", "{\"upto\":5000}");
            assertEquals(0L, ((Number) Json.parseObject(again.body()).get("produced")).longValue());
            assertEquals(5000L, db.rollupRule("r1").orElseThrow().watermark());

            // POST /api/v1/compact（省略 measurement 合并全部）
            HttpResponse<String> compact = send(client, "POST", base + "/api/v1/compact", "{}");
            assertEquals(200, compact.statusCode(), compact.body());
            long merged = ((Number) Json.parseObject(compact.body()).get("merged")).longValue();
            assertTrue(merged >= 6, "cpu 与 rollup 目标至少各合并 3 点: " + merged);
            // 合并后再合并返回 0（每测量只剩一个跨分区段）
            HttpResponse<String> compact2 = send(client, "POST", base + "/api/v1/compact",
                    "{\"measurement\":\"cpu\"}");
            assertEquals(200, compact2.statusCode(), compact2.body());
            assertEquals(0L, ((Number) Json.parseObject(compact2.body()).get("merged")).longValue());
            assertEquals(3, db.queryRaw("cpu", 0, 10_000, Map.of()).size());

            // POST /api/v1/delete：range / series / measurement
            HttpResponse<String> delRange = send(client, "POST", base + "/api/v1/delete",
                    "{\"type\":\"range\",\"measurement\":\"cpu\",\"from\":0,\"to\":1000}");
            assertEquals(200, delRange.statusCode(), delRange.body());
            assertEquals(2, db.queryRaw("cpu", 0, 10_000, Map.of()).size());

            HttpResponse<String> delSeries = send(client, "POST", base + "/api/v1/delete",
                    "{\"type\":\"series\",\"measurement\":\"cpu\",\"tags\":{\"host\":\"b\",\"env\":\"dev\"}}");
            assertEquals(200, delSeries.statusCode(), delSeries.body());
            assertEquals(1, db.queryRaw("cpu", 0, 10_000, Map.of()).size());

            HttpResponse<String> delMeas = send(client, "POST", base + "/api/v1/delete",
                    "{\"type\":\"measurement\",\"measurement\":\"cpu_rollup_1000ms\"}");
            assertEquals(200, delMeas.statusCode(), delMeas.body());
            assertTrue(db.queryRaw("cpu_rollup_1000ms", 0, 10_000, Map.of()).isEmpty());
            // 删除持久化：重开仍只剩 1 个点
            db.flush();

            // POST /api/v1/snapshot
            HttpResponse<String> snap = send(client, "POST", base + "/api/v1/snapshot",
                    "{\"dir\":\"" + snapDir.toString().replace("\\", "\\\\") + "\"}");
            assertEquals(200, snap.statusCode(), snap.body());
            Map<String, Object> snapMap = Json.parseObject(snap.body());
            assertTrue(((Number) snapMap.get("segment_count")).intValue() >= 1);
            assertTrue(Files.isRegularFile(snapDir.resolve(SnapshotInfo.INFO_FILE)));
            SnapshotInfo verified = Tsdb.verifySnapshot(snapDir); // 仍指向数据库目录：snapshot.json 与 manifest 校验应通过
            assertFalse(verified.files().isEmpty());

            // 错误处理
            assertEquals(400, send(client, "GET", base + "/api/v1/series", null).statusCode());
            assertEquals(200, send(client, "GET", base + "/api/v1/tags?measurement=cpu", null).statusCode());
            assertEquals(405, send(client, "POST", base + "/api/v1/series?measurement=cpu", "{}").statusCode());
            assertEquals(405, send(client, "GET", base + "/api/v1/rollup", null).statusCode());
            assertEquals(400, send(client, "POST", base + "/api/v1/delete", "{\"type\":\"bogus\"}").statusCode());
            assertEquals(400, send(client, "POST", base + "/api/v1/delete",
                    "{\"type\":\"series\",\"measurement\":\"cpu\"}").statusCode());
            assertEquals(400, send(client, "POST", base + "/api/v1/compact",
                    "{\"from\":10,\"to\":10}").statusCode());
            assertEquals(400, send(client, "POST", base + "/api/v1/snapshot", "{}").statusCode());
            assertEquals(400, send(client, "POST", base + "/api/v1/rollup", "{\"id\":\"missing\"}").statusCode());
            assertEquals(400, send(client, "POST", base + "/api/v1/snapshot", "{\"dir\":\"" + tmp.resolve("snap")
                    .toString().replace("\\", "\\\\") + "\"}").statusCode(), "非空快照目录应 400");
        }
        // 重开验证删除已落盘
        try (Tsdb reopened = Tsdb.open(tmp.resolve("data"))) {
            assertEquals(1, reopened.queryRaw("cpu", 0, 10_000, Map.of()).size());
            assertTrue(reopened.queryRaw("cpu_rollup_1000ms", 0, 10_000, Map.of()).isEmpty());
        }
    }
}
