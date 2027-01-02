package com.zifang.z.tsdb.cluster;

import com.zifang.z.tsdb.ZTsdbException;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/** 节点间 HTTP 通信客户端（基于 JDK 内置 java.net.http.HttpClient）。 */
public final class ClusterClient {
    public record Response(int status, String body) {
        public boolean ok() {
            return status >= 200 && status < 300;
        }
    }

    private final HttpClient http;
    private final long timeoutMillis;

    public ClusterClient(long timeoutMillis) {
        if (timeoutMillis <= 0) throw new ZTsdbException("timeoutMillis 必须大于 0");
        this.timeoutMillis = timeoutMillis;
        this.http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(timeoutMillis))
                .version(HttpClient.Version.HTTP_1_1)
                .build();
    }

    public Response post(String baseUrl, String path, String jsonBody) {
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(ClusterConfig.normalize(baseUrl) + path))
                    .timeout(Duration.ofMillis(timeoutMillis))
                    .header("Content-Type", "application/json; charset=utf-8")
                    .POST(HttpRequest.BodyPublishers.ofString(jsonBody == null ? "" : jsonBody, StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            return new Response(resp.statusCode(), resp.body());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ZTsdbException("请求被中断: " + baseUrl + path);
        } catch (Exception e) {
            throw new ZTsdbException("请求节点失败 " + baseUrl + path + ": " + e.getMessage());
        }
    }

    public Response get(String baseUrl, String path) {
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(ClusterConfig.normalize(baseUrl) + path))
                    .timeout(Duration.ofMillis(timeoutMillis))
                    .GET()
                    .build();
            HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            return new Response(resp.statusCode(), resp.body());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ZTsdbException("请求被中断: " + baseUrl + path);
        } catch (Exception e) {
            throw new ZTsdbException("请求节点失败 " + baseUrl + path + ": " + e.getMessage());
        }
    }
}
