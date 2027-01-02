package com.zifang.z.tsdb;

import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TsdbHttpServerTest {
    private static HttpResponse<String> send(HttpClient client, String method, String url, String body,
                                            String contentType) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(5));
        if ("POST".equals(method)) {
            b.header("Content-Type", contentType == null ? "application/json" : contentType);
            b.POST(HttpRequest.BodyPublishers.ofString(body == null ? "" : body));
        } else {
            b.GET();
        }
        return client.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void writeQuerySqlMetricsAndErrors() throws Exception {
        HttpClient client = HttpClient.newHttpClient();
        try (Tsdb db = Tsdb.inMemory(); TsdbHttpServer server = TsdbHttpServer.start(db, 0)) {
            String base = "http://127.0.0.1:" + server.port();

            HttpResponse<String> health = send(client, "GET", base + "/health", null, null);
            assertEquals(200, health.statusCode());
            assertEquals("ok", Json.parseObject(health.body()).get("status"));

            // 单点写入
            String single = "{\"measurement\":\"cpu\",\"timestamp\":1000,\"tags\":{\"host\":\"a\"},"
                    + "\"fields\":{\"v\":1.5,\"n\":7,\"ok\":true}}";
            HttpResponse<String> w1 = send(client, "POST", base + "/api/v1/write", single, null);
            assertEquals(200, w1.statusCode(), w1.body());
            assertEquals(1L, Json.parseObject(w1.body()).get("written"));

            // 批量写入（points 数组）
            String batch = "{\"measurement\":\"cpu\",\"points\":["
                    + "{\"timestamp\":2000,\"tags\":{\"host\":\"a\"},\"fields\":{\"v\":2.5,\"msg\":\"disk error\"}},"
                    + "{\"timestamp\":3000,\"tags\":{\"host\":\"b\"},\"fields\":{\"v\":10.0,\"msg\":\"ok\"}}]}";
            HttpResponse<String> w2 = send(client, "POST", base + "/api/v1/write", batch, null);
            assertEquals(200, w2.statusCode(), w2.body());
            assertEquals(2L, Json.parseObject(w2.body()).get("written"));

            // 数组写入（ISO 时间）
            String arr = "[{\"measurement\":\"mem\",\"timestamp\":\"2023-11-14T00:00:00Z\","
                    + "\"tags\":{\"x\":\"y\"},\"fields\":{\"used\":42}}]";
            HttpResponse<String> w3 = send(client, "POST", base + "/api/v1/write", arr, null);
            assertEquals(200, w3.statusCode(), w3.body());

            // query_raw
            String q = "{\"measurement\":\"cpu\",\"from\":0,\"to\":10000}";
            HttpResponse<String> qr = send(client, "POST", base + "/api/v1/query_raw", q, null);
            assertEquals(200, qr.statusCode(), qr.body());
            Map<String, Object> qrMap = Json.parseObject(qr.body());
            assertEquals(3L, ((Number) qrMap.get("count")).longValue());
            List<?> pts = (List<?>) qrMap.get("points");
            assertEquals(3, pts.size());

            String qDesc = "{\"measurement\":\"cpu\",\"from\":0,\"to\":10000,\"order\":\"desc\",\"limit\":1,"
                    + "\"tags\":{\"host\":\"a\"}}";
            HttpResponse<String> qr2 = send(client, "POST", base + "/api/v1/query_raw", qDesc, null);
            Map<String, Object> qr2Map = Json.parseObject(qr2.body());
            assertEquals(1L, ((Number) qr2Map.get("count")).longValue());
            Map<?, ?> p0 = (Map<?, ?>) ((List<?>) qr2Map.get("points")).get(0);
            assertEquals(2000L, ((Number) p0.get("timestamp")).longValue());

            // 全文检索
            String qMatch = "{\"measurement\":\"cpu\",\"match\":{\"msg\":\"disk\"}}";
            HttpResponse<String> qr3 = send(client, "POST", base + "/api/v1/query_raw", qMatch, null);
            assertEquals(1L, ((Number) Json.parseObject(qr3.body()).get("count")).longValue());

            // 聚合查询
            String agg = "{\"measurement\":\"cpu\",\"field\":\"v\",\"agg\":\"sum\",\"interval\":1000,"
                    + "\"from\":0,\"to\":10000,\"groupBy\":[\"host\"],\"fill\":\"null\"}";
            HttpResponse<String> qa = send(client, "POST", base + "/api/v1/query", agg, null);
            assertEquals(200, qa.statusCode(), qa.body());
            List<?> series = (List<?>) Json.parseObject(qa.body()).get("series");
            assertEquals(2, series.size());

            // SQL（JSON 请求体）
            String sqlBody = "{\"sql\":\"SELECT host, sum(v) AS s FROM cpu GROUP BY host ORDER BY s DESC\"}";
            HttpResponse<String> sqlResp = send(client, "POST", base + "/api/v1/sql", sqlBody, null);
            assertEquals(200, sqlResp.statusCode(), sqlResp.body());
            Map<String, Object> sqlMap = Json.parseObject(sqlResp.body());
            assertEquals(List.of("host", "s"), sqlMap.get("columns"));
            List<?> rows = (List<?>) sqlMap.get("rows");
            assertEquals(2, rows.size());
            assertEquals("b", ((List<?>) rows.get(0)).get(0));

            // SQL（纯文本请求体）
            HttpResponse<String> sqlText = send(client, "POST", base + "/api/v1/sql",
                    "SELECT count(*) AS c FROM cpu WHERE host='a'", "text/plain");
            assertEquals(200, sqlText.statusCode(), sqlText.body());
            Map<String, Object> sqlTextMap = Json.parseObject(sqlText.body());
            assertEquals(2L, ((Number) ((List<?>) ((List<?>) sqlTextMap.get("rows")).get(0)).get(0)).longValue());

            // measurements / stats / metrics
            HttpResponse<String> ms = send(client, "GET", base + "/api/v1/measurements", null, null);
            assertTrue(ms.body().contains("cpu") && ms.body().contains("mem"));
            HttpResponse<String> stats = send(client, "GET", base + "/stats", null, null);
            assertTrue(Json.parseObject(stats.body()).containsKey("points"));
            HttpResponse<String> metrics = send(client, "GET", base + "/metrics", null, null);
            assertEquals(200, metrics.statusCode());
            assertTrue(metrics.body().contains("writes_total"));

            // 错误处理
            HttpResponse<String> bad = send(client, "POST", base + "/api/v1/write", "{not-json", null);
            assertEquals(400, bad.statusCode());
            assertTrue(Json.parseObject(bad.body()).containsKey("error"));
            HttpResponse<String> missing = send(client, "POST", base + "/api/v1/write",
                    "{\"measurement\":\"cpu\",\"fields\":{\"v\":1}}", null);
            assertEquals(400, missing.statusCode());
            HttpResponse<String> wrongMethod = send(client, "GET", base + "/api/v1/write", null, null);
            assertEquals(405, wrongMethod.statusCode());
            HttpResponse<String> notFound = send(client, "GET", base + "/nope", null, null);
            assertEquals(404, notFound.statusCode());
            HttpResponse<String> badSql = send(client, "POST", base + "/api/v1/sql", "{\"sql\":\"SELEC\"}", null);
            assertEquals(400, badSql.statusCode());
            assertFalse(db.measurements().isEmpty());
        }
    }
}
