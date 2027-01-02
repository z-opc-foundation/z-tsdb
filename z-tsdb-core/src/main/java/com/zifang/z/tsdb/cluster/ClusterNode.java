package com.zifang.z.tsdb.cluster;

import com.zifang.z.tsdb.Json;
import com.zifang.z.tsdb.RawPoint;
import com.zifang.z.tsdb.RawQuery;
import com.zifang.z.tsdb.Tsdb;
import com.zifang.z.tsdb.TsdbHttpServer;
import com.zifang.z.tsdb.WritePoint;
import com.zifang.z.tsdb.ZTsdbException;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 轻量集群节点：静态成员 + rendezvous 哈希按 measurement 分片 + 同步复制到 N 个副本 + 读失败自动回退副本。
 *
 * <p>能力边界（有意为之）：不做共识 / 选主，写操作要求所有目标副本成功（任一失败即抛错，可能已部分写入），
 * 成员变更需人工同步配置，无 hinted handoff 与自动重新分片。适合单写多读、可容忍短暂不一致的家庭/小型部署。</p>
 */
public final class ClusterNode implements AutoCloseable {
    private final Tsdb db;
    private final TsdbHttpServer http;
    private final ClusterConfig config;
    private final String selfUrl;
    private final ClusterClient client;

    public ClusterNode(Tsdb db, TsdbHttpServer http, ClusterConfig config, String selfUrl) {
        if (db == null || http == null || config == null) throw new ZTsdbException("db/http/config 不能为空");
        if (http.db() != db) throw new ZTsdbException("http 服务必须绑定同一个 db 实例");
        this.selfUrl = ClusterConfig.normalize(selfUrl);
        if (!config.members().contains(this.selfUrl)) {
            throw new ZTsdbException("selfUrl 不在集群成员列表中: " + this.selfUrl);
        }
        this.db = db;
        this.http = http;
        this.config = config;
        this.client = new ClusterClient(config.requestTimeoutMillis());
    }

    /** 创建并启动本节点 HTTP 服务（监听 selfUrl 的端口，端口必须显式指定）。 */
    public ClusterNode(Tsdb db, ClusterConfig config, String selfUrl) {
        this(db, startOwnServer(db, selfUrl), config, selfUrl);
    }

    private static TsdbHttpServer startOwnServer(Tsdb db, String selfUrl) {
        URI uri;
        try {
            uri = URI.create(ClusterConfig.normalize(selfUrl));
        } catch (IllegalArgumentException e) {
            throw new ZTsdbException("selfUrl 非法: " + selfUrl);
        }
        int port = uri.getPort();
        if (port <= 0) throw new ZTsdbException("selfUrl 必须带显式端口: " + selfUrl);
        String host = uri.getHost();
        if (host == null || host.isBlank() || host.equals("localhost")) host = "127.0.0.1";
        return new TsdbHttpServer(db, host, port).start();
    }

    public Tsdb db() {
        return db;
    }

    public TsdbHttpServer http() {
        return http;
    }

    public ClusterConfig config() {
        return config;
    }

    public String selfUrl() {
        return selfUrl;
    }

    /** 某个 measurement 的副本所在节点列表（第一个为主副本），所有节点计算结果一致。 */
    public List<String> owners(String measurement) {
        if (measurement == null || measurement.isBlank()) throw new ZTsdbException("measurement 不能为空");
        List<String> sorted = new ArrayList<>(config.members());
        sorted.sort((a, b) -> {
            int c = Long.compare(score(measurement, b), score(measurement, a));
            return c != 0 ? c : a.compareTo(b);
        });
        int n = Math.min(config.replicationFactor(), sorted.size());
        return List.copyOf(new ArrayList<>(sorted.subList(0, n)));
    }

    static long score(String measurement, String member) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] d = md.digest((measurement + "\u0000" + member).getBytes(StandardCharsets.UTF_8));
            long v = 0;
            for (int i = 0; i < 8; i++) v = (v << 8) | (d[i] & 0xffL);
            return v & 0x7fffffffffffffffL;
        } catch (Exception e) {
            throw new ZTsdbException("哈希计算失败: " + e.getMessage(), e);
        }
    }

    // ------------------------------------------------------------------ write

    public void write(String measurement, long timestamp, Map<String, String> tags, Map<String, Object> fields) {
        writeBatch(List.of(new WritePoint(measurement, timestamp, tags, fields)));
    }

    public void write(WritePoint point) {
        if (point == null) throw new ZTsdbException("写入点不能为 null");
        writeBatch(List.of(point));
    }

    /** 批量写：按 measurement 分组路由到各自副本，同步复制到所有 owner。 */
    public void writeBatch(List<WritePoint> batch) {
        if (batch == null || batch.isEmpty()) return;
        Map<String, List<WritePoint>> byMeasurement = new LinkedHashMap<>();
        for (WritePoint p : batch) {
            if (p == null) throw new ZTsdbException("写入点不能为 null");
            byMeasurement.computeIfAbsent(p.measurement(), k -> new ArrayList<>()).add(p);
        }
        List<String> failures = new ArrayList<>();
        for (Map.Entry<String, List<WritePoint>> e : byMeasurement.entrySet()) {
            for (String owner : owners(e.getKey())) {
                try {
                    if (isSelf(owner)) {
                        db.writeBatch(e.getValue());
                    } else {
                        String body = writeJson(e.getKey(), e.getValue());
                        ClusterClient.Response resp = client.post(owner, "/api/v1/write", body);
                        if (!resp.ok()) throw new ZTsdbException("HTTP " + resp.status() + ": " + resp.body());
                    }
                } catch (RuntimeException ex) {
                    failures.add(owner + " (" + ex.getMessage() + ")");
                }
            }
        }
        if (!failures.isEmpty()) {
            throw new ZTsdbException("集群写入存在失败副本: " + String.join("; ", failures));
        }
    }

    // ------------------------------------------------------------------ read

    /** 读取原始点：依次尝试 owner 列表，第一个失败自动回退到下一个副本。 */
    public List<RawPoint> queryRaw(String measurement, long from, long to, Map<String, String> tagFilters) {
        return readFromOwners(measurement, from, to, tagFilters, null);
    }

    public List<RawPoint> queryRaw(String measurement, long from, long to) {
        return queryRaw(measurement, from, to, Map.of());
    }

    /** 集群全文检索（按 measurement 路由到副本，失败回退）。 */
    public List<RawPoint> search(String measurement, String field, String query, long from, long to) {
        if (field == null || field.isBlank()) throw new ZTsdbException("全文匹配字段不能为空");
        if (query == null || query.isBlank()) throw new ZTsdbException("全文查询词不能为空");
        return readFromOwners(measurement, from, to, Map.of(), Map.of(field, query));
    }

    public List<RawPoint> search(String measurement, String field, String query) {
        return search(measurement, field, query, Long.MIN_VALUE, Long.MAX_VALUE);
    }

    // ------------------------------------------------------------------ admin（按 owner 广播）

    /** 按 measurement 路由到全部 owner 并删除时间范围 [from, to) 内的点；任一 owner 失败抛错。 */
    public void deleteRange(String measurement, long from, long to) {
        if (measurement == null || measurement.isBlank()) throw new ZTsdbException("measurement 不能为空");
        if (from >= to) throw new ZTsdbException("deleteRange 需要 from < to");
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("type", "range");
        req.put("measurement", measurement);
        req.put("from", from);
        req.put("to", to);
        broadcastDelete(measurement, req, owner -> db.deleteRange(measurement, from, to));
    }

    /** 按 measurement + 精确标签集匹配序列，在所有 owner 上删除该序列。 */
    public void deleteSeries(String measurement, Map<String, String> exactTags) {
        if (measurement == null || measurement.isBlank()) throw new ZTsdbException("measurement 不能为空");
        if (exactTags == null || exactTags.isEmpty()) throw new ZTsdbException("deleteSeries 需要非空标签");
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("type", "series");
        req.put("measurement", measurement);
        req.put("tags", exactTags);
        broadcastDelete(measurement, req, owner -> db.deleteSeries(measurement, exactTags));
    }

    /** 在所有 owner 上删除整个 measurement。 */
    public void deleteMeasurement(String measurement) {
        if (measurement == null || measurement.isBlank()) throw new ZTsdbException("measurement 不能为空");
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("type", "measurement");
        req.put("measurement", measurement);
        broadcastDelete(measurement, req, owner -> db.deleteMeasurement(measurement));
    }

    /**
     * 在所有 owner 上执行跨分区段合并，返回各 owner 返回的合并点数之和；任一 owner 失败抛错。
     * 单副本 measurement 时只在该 owner 上执行，其他节点无数据可合并。
     */
    public int compactRange(String measurement, long from, long to) {
        if (measurement == null || measurement.isBlank()) throw new ZTsdbException("measurement 不能为空");
        if (from >= to) throw new ZTsdbException("compactRange 需要 from < to");
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("measurement", measurement);
        req.put("from", from);
        req.put("to", to);
        String body = Json.stringify(req);
        List<String> failures = new ArrayList<>();
        int total = 0;
        for (String owner : owners(measurement)) {
            try {
                if (isSelf(owner)) {
                    total += db.compactRange(measurement, from, to);
                } else {
                    ClusterClient.Response resp = client.post(owner, "/api/v1/compact", body);
                    if (!resp.ok()) throw new ZTsdbException("HTTP " + resp.status() + ": " + resp.body());
                    Map<String, Object> rm = Json.parseObject(resp.body());
                    if (!(rm.get("merged") instanceof Number n)) throw new ZTsdbException("节点响应缺少 merged");
                    total += n.intValue();
                }
            } catch (RuntimeException e) {
                failures.add(owner + " (" + e.getMessage() + ")");
            }
        }
        if (!failures.isEmpty()) {
            throw new ZTsdbException("集群合并存在失败副本: " + String.join("; ", failures));
        }
        return total;
    }

    private void broadcastDelete(String measurement, Map<String, Object> req,
                                 java.util.function.Consumer<String> localAction) {
        String body = Json.stringify(req);
        List<String> failures = new ArrayList<>();
        for (String owner : owners(measurement)) {
            try {
                if (isSelf(owner)) {
                    localAction.accept(owner);
                } else {
                    ClusterClient.Response resp = client.post(owner, "/api/v1/delete", body);
                    if (!resp.ok()) throw new ZTsdbException("HTTP " + resp.status() + ": " + resp.body());
                }
            } catch (RuntimeException e) {
                failures.add(owner + " (" + e.getMessage() + ")");
            }
        }
        if (!failures.isEmpty()) {
            throw new ZTsdbException("集群删除存在失败副本: " + String.join("; ", failures));
        }
    }

    private List<RawPoint> readFromOwners(String measurement, long from, long to, Map<String, String> tagFilters,
                                          Map<String, String> match) {
        List<String> owners = owners(measurement);
        List<String> failures = new ArrayList<>();
        RuntimeException last = null;
        Map<String, String> tags = tagFilters == null ? Map.of() : tagFilters;
        for (String owner : owners) {
            try {
                if (isSelf(owner)) {
                    RawQuery q = RawQuery.builder(measurement).range(from, to).tags(tags);
                    if (match != null) {
                        for (Map.Entry<String, String> e : match.entrySet()) q.match(e.getKey(), e.getValue());
                    }
                    return db.queryRaw(q.build());
                }
                Map<String, Object> req = new LinkedHashMap<>();
                req.put("measurement", measurement);
                req.put("from", from);
                req.put("to", to);
                req.put("tags", tags);
                if (match != null) req.put("match", match);
                ClusterClient.Response resp = client.post(owner, "/api/v1/query_raw", Json.stringify(req));
                if (!resp.ok()) throw new ZTsdbException("HTTP " + resp.status() + ": " + resp.body());
                return parsePoints(Json.parseObject(resp.body()));
            } catch (RuntimeException e) {
                failures.add(owner + " (" + e.getMessage() + ")");
                last = e;
            }
        }
        throw new ZTsdbException("所有副本读取失败 [" + measurement + "]: " + String.join("; ", failures), last);
    }

    /** 各成员健康状态（自身直接视为在线）。 */
    public Map<String, Boolean> health() {
        Map<String, Boolean> result = new LinkedHashMap<>();
        for (String member : config.members()) {
            if (isSelf(member)) {
                result.put(member, true);
                continue;
            }
            try {
                ClusterClient.Response r = client.get(member, "/health");
                result.put(member, r.ok());
            } catch (RuntimeException e) {
                result.put(member, false);
            }
        }
        return result;
    }

    /** 只停 HTTP 服务、保留本地 db 打开（用于模拟节点失联后离线检查本地副本）。 */
    public void stopHttp() {
        http.stop();
    }

    @Override
    public void close() {
        try {
            http.close();
        } finally {
            db.close();
        }
    }

    // ------------------------------------------------------------------ helpers

    private boolean isSelf(String member) {
        return selfUrl.equals(member);
    }

    private static String writeJson(String measurement, List<WritePoint> points) {
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("measurement", measurement);
        List<Map<String, Object>> out = new ArrayList<>(points.size());
        for (WritePoint p : points) {
            Map<String, Object> pm = new LinkedHashMap<>();
            pm.put("timestamp", p.timestamp());
            pm.put("tags", p.tags());
            pm.put("fields", p.fields());
            out.add(pm);
        }
        root.put("points", out);
        return Json.stringify(root);
    }

    private static List<RawPoint> parsePoints(Map<String, Object> resp) {
        Object pts = resp.get("points");
        if (!(pts instanceof List<?> list)) throw new ZTsdbException("节点响应缺少 points 数组");
        List<RawPoint> out = new ArrayList<>(list.size());
        for (Object o : list) {
            if (!(o instanceof Map<?, ?> rawMap)) throw new ZTsdbException("节点响应 points 元素非法");
            Map<String, Object> pm = castMap(rawMap);
            Object tsObj = pm.get("timestamp");
            if (!(tsObj instanceof Number ts)) throw new ZTsdbException("节点响应缺少 timestamp");
            Map<String, String> tags = new LinkedHashMap<>();
            if (pm.get("tags") instanceof Map<?, ?> tm) {
                for (Map.Entry<?, ?> e : tm.entrySet()) {
                    if (e.getValue() != null) tags.put(String.valueOf(e.getKey()), String.valueOf(e.getValue()));
                }
            }
            Map<String, Object> fields = new LinkedHashMap<>();
            if (pm.get("fields") instanceof Map<?, ?> fm) {
                for (Map.Entry<?, ?> e : fm.entrySet()) {
                    Object v = e.getValue();
                    if (v == null) continue;
                    if (v instanceof Number n) {
                        if (n instanceof Double || n instanceof Float) fields.put(String.valueOf(e.getKey()), n.doubleValue());
                        else fields.put(String.valueOf(e.getKey()), n.longValue());
                    } else {
                        fields.put(String.valueOf(e.getKey()), v);
                    }
                }
            }
            out.add(new RawPoint(ts.longValue(), tags, fields));
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> castMap(Map<?, ?> m) {
        return (Map<String, Object>) m;
    }
}
