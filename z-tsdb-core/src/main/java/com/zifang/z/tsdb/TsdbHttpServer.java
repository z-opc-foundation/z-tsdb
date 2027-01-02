package com.zifang.z.tsdb;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * 基于 JDK 内置 {@code com.sun.net.httpserver} 的零依赖 HTTP API 服务。
 *
 * <p>端点：</p>
 * <ul>
 *   <li>GET  /dashboard          内置可观测性前端控制台（单页 HTML，零外部依赖）</li>
 *   <li>GET  /health</li>
 *   <li>GET  /stats</li>
 *   <li>GET  /metrics （Prometheus 文本格式）</li>
 *   <li>GET  /api/v1/overview     前端总览：统计 + 指标 + 慢操作 + measurement 列表 + rollup 规则</li>
 *   <li>GET  /api/v1/measurements</li>
 *   <li>POST /api/v1/write       写入点（单点 / 批量 / 数组）</li>
 *   <li>POST /api/v1/query_raw   原始点查询</li>
 *   <li>POST /api/v1/query       聚合查询</li>
 *   <li>POST /api/v1/sql         SQL 查询（JSON {"sql":"..."} 或请求体直接为 SQL 文本）</li>
 *   <li>GET  /api/v1/series?measurement=   列出某 measurement 的标签序列</li>
 *   <li>GET  /api/v1/tags?measurement=     列出某 measurement 的标签键与每个键的取值</li>
 *   <li>GET  /api/v1/rollups               列出持久化 rollup 规则</li>
 *   <li>POST /api/v1/rollup               触发 rollup（{"id":"...","upto":ms}，省略 id 表示全部规则）</li>
 *   <li>POST /api/v1/delete               删除（type = range / before / series / measurement / retention）</li>
 *   <li>POST /api/v1/compact              跨分区段合并（measurement 可选，省略则全测量；from/to 可选）</li>
 *   <li>POST /api/v1/snapshot             生成一致性快照（{"dir":"..."}）</li>
 * </ul>
 */
public final class TsdbHttpServer implements AutoCloseable {
    private static final int MAX_BODY_BYTES = 32 * 1024 * 1024;
    public static final String VERSION = "3.2.0";
    private static final String DASHBOARD_RESOURCE = "/com/zifang/z/tsdb/dashboard.html";

    private final Tsdb db;
    private final HttpServer server;
    private final ExecutorService executor;
    private final byte[] dashboardHtml;
    private volatile boolean started;
    private volatile boolean closed;

    public TsdbHttpServer(Tsdb db, int port) {
        this(db, "127.0.0.1", port);
    }

    public TsdbHttpServer(Tsdb db, String host, int port) {
        if (db == null) throw new ZTsdbException("db 不能为空");
        this.db = db;
        this.dashboardHtml = loadDashboard();
        try {
            this.server = HttpServer.create(new InetSocketAddress(host, port), 0);
        } catch (IOException e) {
            throw new ZTsdbException("启动 HTTP 服务失败: " + e.getMessage(), e);
        }
        this.executor = Executors.newFixedThreadPool(4, r -> {
            Thread t = new Thread(r, "z-tsdb-http");
            t.setDaemon(true);
            return t;
        });
        server.createContext("/dashboard", this::handleDashboard);
        server.createContext("/health", ex -> handle(ex, () -> Map.of("status", "ok")));
        server.createContext("/api/v1/overview", this::handleOverview);
        server.createContext("/stats", ex -> handle(ex, db::metricsSnapshot));
        server.createContext("/metrics", this::handleMetrics);
        server.createContext("/api/v1/measurements", ex -> handle(ex, () -> Map.of("measurements", db.measurements())));
        server.createContext("/api/v1/write", this::handleWrite);
        server.createContext("/api/v1/query_raw", this::handleQueryRaw);
        server.createContext("/api/v1/query", this::handleQuery);
        server.createContext("/api/v1/sql", this::handleSql);
        server.createContext("/api/v1/series", this::handleSeries);
        server.createContext("/api/v1/tags", this::handleTags);
        server.createContext("/api/v1/rollups", this::handleRollups);
        server.createContext("/api/v1/rollup", this::handleRollup);
        server.createContext("/api/v1/delete", this::handleDelete);
        server.createContext("/api/v1/compact", this::handleCompact);
        server.createContext("/api/v1/snapshot", this::handleSnapshot);
        server.createContext("/", ex -> {
            if ("GET".equals(ex.getRequestMethod()) && "/".equals(ex.getRequestURI().getPath())) {
                Map<String, Object> info = new LinkedHashMap<>();
                info.put("name", "z-tsdb");
                info.put("version", VERSION);
                info.put("dashboard", "/dashboard");
                info.put("endpoints", List.of("/dashboard", "/health", "/stats", "/metrics", "/api/v1/overview", "/api/v1/measurements",
                        "/api/v1/write", "/api/v1/query_raw", "/api/v1/query", "/api/v1/sql",
                        "/api/v1/series", "/api/v1/tags", "/api/v1/rollups", "/api/v1/rollup",
                        "/api/v1/delete", "/api/v1/compact", "/api/v1/snapshot"));
                respond(ex, 200, Json.stringify(info));
            } else {
                respondError(ex, 404, "未找到路径: " + ex.getRequestURI().getPath());
            }
        });
    }

    public TsdbHttpServer start() {
        if (closed) throw new ZTsdbException("HTTP 服务已关闭");
        if (!started) {
            server.setExecutor(executor);
            server.start();
            started = true;
        }
        return this;
    }

    /** 创建并启动服务（port = 0 表示随机可用端口）。 */
    public static TsdbHttpServer start(Tsdb db, int port) {
        return new TsdbHttpServer(db, port).start();
    }

    public int port() {
        return server.getAddress().getPort();
    }

    public InetSocketAddress address() {
        return server.getAddress();
    }

    public Tsdb db() {
        return db;
    }

    public void stop() {
        if (closed) return;
        closed = true;
        if (started) server.stop(0);
        executor.shutdownNow();
    }

    @Override
    public void close() {
        stop();
    }

    // ------------------------------------------------------------------ handlers

    private interface BodySupplier {
        Object get() throws Exception;
    }

    private void handle(HttpExchange ex, BodySupplier supplier) throws IOException {
        try {
            if (!"GET".equals(ex.getRequestMethod()) && !"POST".equals(ex.getRequestMethod())) {
                respondError(ex, 405, "不支持的方法: " + ex.getRequestMethod());
                return;
            }
            Object result = supplier.get();
            respond(ex, 200, Json.stringify(result));
        } catch (Exception e) {
            respondException(ex, e);
        }
    }

    private void handleDashboard(HttpExchange ex) throws IOException {
        try {
            if (!"GET".equals(ex.getRequestMethod())) {
                respondError(ex, 405, "仅支持 GET");
                return;
            }
            ex.getResponseHeaders().set("Content-Type", "text/html; charset=utf-8");
            ex.getResponseHeaders().set("Cache-Control", "no-cache");
            ex.sendResponseHeaders(200, dashboardHtml.length);
            try (OutputStream out = ex.getResponseBody()) {
                out.write(dashboardHtml);
            }
        } catch (Exception e) {
            respondException(ex, e);
        }
    }

    private void handleOverview(HttpExchange ex) throws IOException {
        try {
            if (!"GET".equals(ex.getRequestMethod())) {
                respondError(ex, 405, "仅支持 GET");
                return;
            }
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("name", "z-tsdb");
            out.put("version", VERSION);
            out.put("now", System.currentTimeMillis());
            out.put("partition_millis", db.partitionMillis());
            out.put("retention_millis", db.retentionMillis());
            out.put("stats", statsToMap(db.stats()));
            out.put("metrics", db.metricsSnapshot());
            out.put("slow_ops", db.metrics().slowOpRows());
            Map<String, TsdbStats> byMeasurement = db.statsByMeasurement();
            List<Map<String, Object>> measurements = new ArrayList<>();
            for (String name : db.measurements()) {
                Map<String, Object> mm = new LinkedHashMap<>();
                mm.put("name", name);
                MeasurementSchema schema = db.schema(name);
                Map<String, Object> fields = new LinkedHashMap<>();
                if (schema != null) {
                    for (Map.Entry<String, FieldType> fe : schema.fields().entrySet()) {
                        fields.put(fe.getKey(), fe.getValue().name());
                    }
                }
                mm.put("fields", fields);
                TsdbStats st = byMeasurement.get(name);
                mm.put("stats", st == null ? null : statsToMap(st));
                measurements.add(mm);
            }
            out.put("measurements", measurements);
            List<Map<String, Object>> rules = new ArrayList<>();
            for (RollupRule r : db.rollupRules()) rules.add(ruleToMap(r));
            out.put("rollups", rules);
            respond(ex, 200, Json.stringify(out));
        } catch (Exception e) {
            respondException(ex, e);
        }
    }

    private static byte[] loadDashboard() {
        try (InputStream in = TsdbHttpServer.class.getResourceAsStream(DASHBOARD_RESOURCE)) {
            if (in == null) throw new ZTsdbException("缺少内置控制台资源: " + DASHBOARD_RESOURCE);
            return in.readAllBytes();
        } catch (IOException e) {
            throw new ZTsdbException("读取内置控制台资源失败: " + e.getMessage(), e);
        }
    }

    private static Map<String, Object> statsToMap(TsdbStats s) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("measurements", s.measurements());
        m.put("series", s.series());
        m.put("points", s.points());
        m.put("memory_points", s.memoryPoints());
        m.put("disk_points", s.diskPoints());
        m.put("partitions", s.partitions());
        m.put("segments", s.segments());
        m.put("segment_bytes", s.segmentBytes());
        m.put("wal_bytes", s.walBytes());
        m.put("min_timestamp", s.minTimestamp());
        m.put("max_timestamp", s.maxTimestamp());
        return m;
    }

    private void handleMetrics(HttpExchange ex) throws IOException {
        try {
            if (!"GET".equals(ex.getRequestMethod())) {
                respondError(ex, 405, "仅支持 GET");
                return;
            }
            byte[] bytes = db.prometheusMetrics().getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
            ex.sendResponseHeaders(200, bytes.length);
            try (OutputStream out = ex.getResponseBody()) {
                out.write(bytes);
            }
        } catch (Exception e) {
            respondException(ex, e);
        }
    }

    private void handleWrite(HttpExchange ex) throws IOException {
        try {
            if (!"POST".equals(ex.getRequestMethod())) {
                respondError(ex, 405, "仅支持 POST");
                return;
            }
            String body = readBody(ex);
            List<WritePoint> points = parseWritePoints(Json.parse(body));
            db.writeBatch(points);
            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("written", points.size());
            respond(ex, 200, Json.stringify(resp));
        } catch (Exception e) {
            respondException(ex, e);
        }
    }

    private void handleQueryRaw(HttpExchange ex) throws IOException {
        try {
            if (!"POST".equals(ex.getRequestMethod())) {
                respondError(ex, 405, "仅支持 POST");
                return;
            }
            Map<String, Object> req = Json.parseObject(readBody(ex));
            String measurement = requiredString(req, "measurement");
            RawQuery q = RawQuery.builder(measurement);
            if (req.get("from") != null) q.from(asLong(req.get("from"), "from"));
            if (req.get("to") != null) q.to(asLong(req.get("to"), "to"));
            Object tags = req.get("tags");
            if (tags instanceof Map<?, ?> tm) {
                for (Map.Entry<?, ?> e : tm.entrySet()) {
                    q.tag(String.valueOf(e.getKey()), String.valueOf(e.getValue()));
                }
            }
            if (req.get("where") instanceof Map<?, ?> wm) {
                for (Map.Entry<?, ?> e : wm.entrySet()) {
                    q.where(parseTagMatcher(String.valueOf(e.getKey()), e.getValue()));
                }
            }
            if (req.get("match") instanceof Map<?, ?> mm) {
                for (Map.Entry<?, ?> e : mm.entrySet()) {
                    q.match(String.valueOf(e.getKey()), String.valueOf(e.getValue()));
                }
            }
            if (req.get("order") != null) {
                q.order("desc".equalsIgnoreCase(String.valueOf(req.get("order")))
                        ? RawQuery.Order.DESC : RawQuery.Order.ASC);
            }
            if (req.get("limit") != null) q.limit((int) asLong(req.get("limit"), "limit"));
            if (req.get("offset") != null) q.offset((int) asLong(req.get("offset"), "offset"));
            List<RawPoint> points = db.queryRaw(q);
            List<Map<String, Object>> out = new ArrayList<>(points.size());
            for (RawPoint p : points) out.add(pointToMap(p));
            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("points", out);
            resp.put("count", out.size());
            respond(ex, 200, Json.stringify(resp));
        } catch (Exception e) {
            respondException(ex, e);
        }
    }

    private void handleQuery(HttpExchange ex) throws IOException {
        try {
            if (!"POST".equals(ex.getRequestMethod())) {
                respondError(ex, 405, "仅支持 POST");
                return;
            }
            Map<String, Object> req = Json.parseObject(readBody(ex));
            String measurement = requiredString(req, "measurement");
            String field = requiredString(req, "field");
            TsQuery q = TsQuery.builder(measurement).field(field);
            if (req.get("from") != null) q.from(asLong(req.get("from"), "from"));
            if (req.get("to") != null) q.to(asLong(req.get("to"), "to"));
            if (req.get("interval") != null) q.interval(asLong(req.get("interval"), "interval"));
            if (req.get("timeOffset") != null) q.timeOffset(asLong(req.get("timeOffset"), "timeOffset"));
            if (req.get("agg") != null) {
                TsQuery.Agg agg;
                try {
                    agg = TsQuery.Agg.valueOf(String.valueOf(req.get("agg")).toUpperCase(Locale.ROOT));
                } catch (IllegalArgumentException e) {
                    throw new ZTsdbException("未知聚合: " + req.get("agg"));
                }
                q.agg(agg);
            }
            if (req.get("quantile") != null) {
                q.quantile(asDouble(req.get("quantile"), "quantile"));
            }
            if (req.get("groupBy") instanceof List<?> gl) {
                for (Object g : gl) q.groupBy(String.valueOf(g));
            }
            if (req.get("fill") != null) {
                try {
                    q.fill(Fill.valueOf(String.valueOf(req.get("fill")).toUpperCase(Locale.ROOT)));
                } catch (IllegalArgumentException e) {
                    throw new ZTsdbException("未知 fill: " + req.get("fill"));
                }
            }
            if (req.get("tags") instanceof Map<?, ?> tm) {
                for (Map.Entry<?, ?> e : tm.entrySet()) {
                    q.tag(String.valueOf(e.getKey()), String.valueOf(e.getValue()));
                }
            }
            if (req.get("match") instanceof Map<?, ?> mm) {
                for (Map.Entry<?, ?> e : mm.entrySet()) {
                    q.match(String.valueOf(e.getKey()), String.valueOf(e.getValue()));
                }
            }
            if (req.get("limit") != null) q.limit((int) asLong(req.get("limit"), "limit"));
            if (req.get("offset") != null) q.skip((int) asLong(req.get("offset"), "offset"));
            TsResult result = db.query(q);
            Map<String, Object> resp = new LinkedHashMap<>();
            List<Map<String, Object>> series = new ArrayList<>();
            for (TsResult.Series s : result.series()) {
                Map<String, Object> sm = new LinkedHashMap<>();
                sm.put("tags", s.tags());
                List<Map<String, Object>> buckets = new ArrayList<>();
                for (TsResult.Bucket b : s.buckets()) {
                    Map<String, Object> bm = new LinkedHashMap<>();
                    bm.put("timestamp", b.timestamp());
                    if (b.isNull() || Double.isNaN(b.value())) bm.put("value", null);
                    else bm.put("value", b.value());
                    bm.put("count", b.count());
                    buckets.add(bm);
                }
                sm.put("buckets", buckets);
                series.add(sm);
            }
            resp.put("series", series);
            respond(ex, 200, Json.stringify(resp));
        } catch (Exception e) {
            respondException(ex, e);
        }
    }

    private void handleSql(HttpExchange ex) throws IOException {
        try {
            if (!"POST".equals(ex.getRequestMethod())) {
                respondError(ex, 405, "仅支持 POST");
                return;
            }
            String body = readBody(ex).trim();
            if (body.isEmpty()) throw new ZTsdbException("请求体不能为空");
            String sql;
            if (body.startsWith("{")) {
                Map<String, Object> req = Json.parseObject(body);
                sql = requiredString(req, "sql");
            } else {
                sql = body;
            }
            SqlResult result = db.querySql(sql);
            Map<String, Object> resp = new LinkedHashMap<>(result.toJsonMap());
            resp.put("scanned_points", result.scannedPoints());
            respond(ex, 200, Json.stringify(resp));
        } catch (Exception e) {
            respondException(ex, e);
        }
    }

    private void handleSeries(HttpExchange ex) throws IOException {
        try {
            if (!"GET".equals(ex.getRequestMethod())) {
                respondError(ex, 405, "仅支持 GET");
                return;
            }
            String measurement = queryParams(ex).get("measurement");
            if (measurement == null || measurement.isBlank()) throw new ZTsdbException("缺少参数: measurement");
            Set<Map<String, String>> all = db.series(measurement);
            List<Map<String, Object>> out = new ArrayList<>(all.size());
            for (Map<String, String> tags : all) {
                Map<String, Object> sm = new LinkedHashMap<>();
                sm.put("tags", tags);
                out.add(sm);
            }
            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("measurement", measurement);
            resp.put("count", out.size());
            resp.put("series", out);
            respond(ex, 200, Json.stringify(resp));
        } catch (Exception e) {
            respondException(ex, e);
        }
    }

    private void handleTags(HttpExchange ex) throws IOException {
        try {
            if (!"GET".equals(ex.getRequestMethod())) {
                respondError(ex, 405, "仅支持 GET");
                return;
            }
            String measurement = queryParams(ex).get("measurement");
            if (measurement == null || measurement.isBlank()) throw new ZTsdbException("缺少参数: measurement");
            List<String> keys = new ArrayList<>(new java.util.TreeSet<>(db.tagKeys(measurement)));
            Map<String, Object> values = new LinkedHashMap<>();
            for (String key : keys) {
                values.put(key, new ArrayList<>(new java.util.TreeSet<>(db.tagValues(measurement, key))));
            }
            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("measurement", measurement);
            resp.put("keys", keys);
            resp.put("values", values);
            respond(ex, 200, Json.stringify(resp));
        } catch (Exception e) {
            respondException(ex, e);
        }
    }

    private void handleRollups(HttpExchange ex) throws IOException {
        try {
            if (!"GET".equals(ex.getRequestMethod())) {
                respondError(ex, 405, "仅支持 GET");
                return;
            }
            List<Map<String, Object>> rules = new ArrayList<>();
            for (RollupRule r : db.rollupRules()) rules.add(ruleToMap(r));
            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("rules", rules);
            respond(ex, 200, Json.stringify(resp));
        } catch (Exception e) {
            respondException(ex, e);
        }
    }

    private void handleRollup(HttpExchange ex) throws IOException {
        try {
            if (!"POST".equals(ex.getRequestMethod())) {
                respondError(ex, 405, "仅支持 POST");
                return;
            }
            String body = readBody(ex).trim();
            Map<String, Object> req = body.isEmpty() ? Map.of() : Json.parseObject(body);
            long upto = req.get("upto") != null ? asLong(req.get("upto"), "upto") : System.currentTimeMillis();
            int produced;
            if (req.get("id") != null && !String.valueOf(req.get("id")).isBlank()) {
                produced = db.runRollup(String.valueOf(req.get("id")), upto);
            } else {
                produced = db.runRollups(upto);
            }
            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("produced", produced);
            resp.put("upto", upto);
            respond(ex, 200, Json.stringify(resp));
        } catch (Exception e) {
            respondException(ex, e);
        }
    }

    private void handleDelete(HttpExchange ex) throws IOException {
        try {
            if (!"POST".equals(ex.getRequestMethod())) {
                respondError(ex, 405, "仅支持 POST");
                return;
            }
            Map<String, Object> req = Json.parseObject(readBody(ex));
            String type = requiredString(req, "type").toLowerCase(Locale.ROOT);
            switch (type) {
                case "range" -> {
                    String m = requiredString(req, "measurement");
                    long from = asLong(req.get("from"), "from");
                    long to = asLong(req.get("to"), "to");
                    db.deleteRange(m, from, to);
                }
                case "before" -> db.deleteBefore(asLong(req.get("cutoff"), "cutoff"));
                case "series" -> {
                    String m = requiredString(req, "measurement");
                    if (!(req.get("tags") instanceof Map<?, ?> tm) || tm.isEmpty()) {
                        throw new ZTsdbException("type=series 需要非空 tags 对象");
                    }
                    Map<String, String> tags = new LinkedHashMap<>();
                    for (Map.Entry<?, ?> e : tm.entrySet()) tags.put(String.valueOf(e.getKey()), String.valueOf(e.getValue()));
                    db.deleteSeries(m, tags);
                }
                case "measurement" -> db.deleteMeasurement(requiredString(req, "measurement"));
                case "retention" -> {
                    long now = req.get("cutoff") != null ? asLong(req.get("cutoff"), "cutoff")
                            : System.currentTimeMillis();
                    db.applyRetention(now);
                }
                default -> throw new ZTsdbException("未知删除类型: " + type);
            }
            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("deleted", true);
            resp.put("type", type);
            respond(ex, 200, Json.stringify(resp));
        } catch (Exception e) {
            respondException(ex, e);
        }
    }

    private void handleCompact(HttpExchange ex) throws IOException {
        try {
            if (!"POST".equals(ex.getRequestMethod())) {
                respondError(ex, 405, "仅支持 POST");
                return;
            }
            String body = readBody(ex).trim();
            Map<String, Object> req = body.isEmpty() ? Map.of() : Json.parseObject(body);
            long from = req.get("from") != null ? asLong(req.get("from"), "from") : Long.MIN_VALUE;
            long to = req.get("to") != null ? asLong(req.get("to"), "to") : Long.MAX_VALUE;
            if (from >= to) throw new ZTsdbException("compact 需要 from < to");
            int merged;
            if (req.get("measurement") != null && !String.valueOf(req.get("measurement")).isBlank()) {
                merged = db.compactRange(String.valueOf(req.get("measurement")), from, to);
            } else {
                merged = 0;
                for (String m : new ArrayList<>(db.measurements())) merged += db.compactRange(m, from, to);
            }
            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("merged", merged);
            respond(ex, 200, Json.stringify(resp));
        } catch (Exception e) {
            respondException(ex, e);
        }
    }

    private void handleSnapshot(HttpExchange ex) throws IOException {
        try {
            if (!"POST".equals(ex.getRequestMethod())) {
                respondError(ex, 405, "仅支持 POST");
                return;
            }
            Map<String, Object> req = Json.parseObject(readBody(ex));
            String dir = requiredString(req, "dir");
            SnapshotInfo info = db.snapshot(Path.of(dir));
            respond(ex, 200, Json.stringify(info.toMap()));
        } catch (Exception e) {
            respondException(ex, e);
        }
    }

    private static Map<String, Object> ruleToMap(RollupRule r) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", r.id());
        m.put("source", r.source());
        m.put("target", r.target());
        m.put("field", r.field());
        m.put("agg", r.agg().name());
        m.put("interval", r.intervalMillis());
        m.put("quantile", r.quantile());
        m.put("watermark", r.watermark());
        return m;
    }

    private static Map<String, String> queryParams(HttpExchange ex) {
        Map<String, String> out = new LinkedHashMap<>();
        String raw = ex.getRequestURI().getRawQuery();
        if (raw == null || raw.isEmpty()) return out;
        for (String pair : raw.split("&")) {
            if (pair.isEmpty()) continue;
            int eq = pair.indexOf('=');
            String k = eq < 0 ? pair : pair.substring(0, eq);
            String v = eq < 0 ? "" : pair.substring(eq + 1);
            out.put(URLDecoder.decode(k, StandardCharsets.UTF_8), URLDecoder.decode(v, StandardCharsets.UTF_8));
        }
        return out;
    }

    // ------------------------------------------------------------------ parse helpers

    private static List<WritePoint> parseWritePoints(Object parsed) {
        List<WritePoint> out = new ArrayList<>();
        if (parsed instanceof List<?> list) {
            for (Object item : list) {
                if (!(item instanceof Map<?, ?> m)) throw new ZTsdbException("写入数组元素必须是对象");
                out.add(parseSinglePoint(castMap(m), null));
            }
            return out;
        }
        if (parsed instanceof Map<?, ?> m) {
            Map<String, Object> top = castMap(m);
            Object pts = top.get("points");
            if (pts instanceof List<?> list) {
                String measurement = top.get("measurement") == null ? null : String.valueOf(top.get("measurement"));
                for (Object item : list) {
                    if (!(item instanceof Map<?, ?> pm)) throw new ZTsdbException("points 元素必须是对象");
                    out.add(parseSinglePoint(castMap(pm), measurement));
                }
                if (out.isEmpty() && measurement == null) throw new ZTsdbException("缺少 measurement");
                return out;
            }
            out.add(parseSinglePoint(top, null));
            return out;
        }
        throw new ZTsdbException("写入请求体必须是对象或数组");
    }

    private static WritePoint parseSinglePoint(Map<String, Object> m, String defaultMeasurement) {
        Object mObj = m.get("measurement");
        String measurement = mObj != null ? String.valueOf(mObj) : defaultMeasurement;
        if (measurement == null || measurement.isBlank()) throw new ZTsdbException("缺少 measurement");
        Object tsObj = m.containsKey("timestamp") ? m.get("timestamp")
                : m.containsKey("time") ? m.get("time") : m.get("ts");
        if (tsObj == null) throw new ZTsdbException("缺少 timestamp");
        long timestamp = parseTimestamp(tsObj);
        Map<String, String> tags = new LinkedHashMap<>();
        if (m.get("tags") != null) {
            if (!(m.get("tags") instanceof Map<?, ?> tm)) throw new ZTsdbException("tags 必须是对象");
            for (Map.Entry<?, ?> e : tm.entrySet()) {
                if (e.getValue() == null) throw new ZTsdbException("标签值不能为 null: " + e.getKey());
                tags.put(String.valueOf(e.getKey()), String.valueOf(e.getValue()));
            }
        }
        if (!(m.get("fields") instanceof Map<?, ?> fm)) throw new ZTsdbException("fields 必须是对象");
        Map<String, Object> fields = new LinkedHashMap<>();
        for (Map.Entry<?, ?> e : fm.entrySet()) {
            Object v = e.getValue();
            if (v == null) throw new ZTsdbException("字段值不能为 null: " + e.getKey());
            if (v instanceof Number n) {
                if (n instanceof Double || n instanceof Float) fields.put(String.valueOf(e.getKey()), n.doubleValue());
                else fields.put(String.valueOf(e.getKey()), n.longValue());
            } else if (v instanceof Boolean || v instanceof String) {
                fields.put(String.valueOf(e.getKey()), v);
            } else {
                throw new ZTsdbException("字段值类型不支持: " + e.getKey());
            }
        }
        return new WritePoint(measurement, timestamp, tags, fields);
    }

    private static long parseTimestamp(Object v) {
        if (v instanceof Number n) return n.longValue();
        if (v instanceof String s) {
            try {
                return Instant.parse(s.trim()).toEpochMilli();
            } catch (DateTimeParseException e) {
                try {
                    return Long.parseLong(s.trim());
                } catch (NumberFormatException ex) {
                    throw new ZTsdbException("时间戳非法: " + s);
                }
            }
        }
        throw new ZTsdbException("时间戳必须是数字或 ISO-8601 字符串");
    }

    private static TagMatcher parseTagMatcher(String key, Object spec) {
        if (spec == null) return TagMatcher.exists(key);
        if (spec instanceof String s) return TagMatcher.eq(key, s);
        if (spec instanceof Map<?, ?> m) {
            Map<String, Object> sm = castMap(m);
            if (sm.containsKey("eq")) return TagMatcher.eq(key, String.valueOf(sm.get("eq")));
            if (sm.containsKey("neq")) return TagMatcher.neq(key, String.valueOf(sm.get("neq")));
            if (sm.containsKey("regex")) return TagMatcher.regex(key, String.valueOf(sm.get("regex")));
            if (sm.containsKey("notRegex")) return TagMatcher.notRegex(key, String.valueOf(sm.get("notRegex")));
            if (sm.containsKey("in")) {
                Object iv = sm.get("in");
                if (!(iv instanceof List<?> list)) throw new ZTsdbException("where.in 必须是数组");
                List<String> vals = new ArrayList<>();
                for (Object o : list) vals.add(String.valueOf(o));
                return TagMatcher.in(key, vals);
            }
        }
        throw new ZTsdbException("无法解析 where 条件: " + key);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> castMap(Map<?, ?> m) {
        return (Map<String, Object>) m;
    }

    private static String requiredString(Map<String, Object> m, String key) {
        Object v = m.get(key);
        if (v == null) throw new ZTsdbException("缺少参数: " + key);
        String s = String.valueOf(v);
        if (s.isBlank()) throw new ZTsdbException("参数不能为空: " + key);
        return s;
    }

    private static long asLong(Object v, String name) {
        if (v instanceof Number n) return n.longValue();
        if (v instanceof String s) {
            try {
                return Long.parseLong(s.trim());
            } catch (NumberFormatException e) {
                throw new ZTsdbException("参数 " + name + " 需要整数");
            }
        }
        throw new ZTsdbException("参数 " + name + " 需要整数");
    }

    private static double asDouble(Object v, String name) {
        if (v instanceof Number n) return n.doubleValue();
        if (v instanceof String s) {
            try {
                return Double.parseDouble(s.trim());
            } catch (NumberFormatException e) {
                throw new ZTsdbException("参数 " + name + " 需要数字");
            }
        }
        throw new ZTsdbException("参数 " + name + " 需要数字");
    }

    private static Map<String, Object> pointToMap(RawPoint p) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("timestamp", p.timestamp());
        m.put("tags", p.tags());
        m.put("fields", p.fields());
        return m;
    }

    private static String readBody(HttpExchange ex) throws IOException {
        try (InputStream in = ex.getRequestBody()) {
            byte[] data = in.readAllBytes();
            if (data.length > MAX_BODY_BYTES) throw new ZTsdbException("请求体过大（上限 " + MAX_BODY_BYTES + " 字节）");
            return new String(data, StandardCharsets.UTF_8);
        }
    }

    private static void respond(HttpExchange ex, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static void respondError(HttpExchange ex, int status, String message) throws IOException {
        Map<String, Object> err = new LinkedHashMap<>();
        err.put("error", message);
        respond(ex, status, Json.stringify(err));
    }

    private static void respondException(HttpExchange ex, Exception e) throws IOException {
        int status = e instanceof ZTsdbException || e instanceof IllegalArgumentException ? 400 : 500;
        String msg = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
        respondError(ex, status, msg);
    }
}
