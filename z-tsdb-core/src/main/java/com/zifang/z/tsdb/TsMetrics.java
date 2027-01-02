package com.zifang.z.tsdb;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 内置观测：写入/查询计数与延迟、慢操作环形记录、flush、删除、WAL 字节、去重、自动 flush、扫描点数等。
 */
public final class TsMetrics {
    public record SlowOp(long timestampMillis, String op, double durationMs, boolean success, String error) {}

    private final long startNanos = System.nanoTime();
    private final Deque<SlowOp> slowOps = new ArrayDeque<>();
    private volatile long slowThresholdMillis = 50;
    private static final int SLOW_OP_CAPACITY = 32;

    private long writes;
    private long batches;
    private long pointsWritten;
    private long queries;
    private long errors;
    private long slowCount;
    private long flushes;
    private long autoFlushes;
    private long flushTimeMillis;
    private long deletes;
    private long dedupedPoints;
    private long walBytes;
    private long manifestCommits;
    private long scannedPoints;
    private long returnedPoints;
    private long blocksLoaded;
    private long blocksSkipped;
    private long segmentsPruned;
    private long backgroundCompactions;
    private long backgroundCompactionTimeMillis;
    private long totalLatencyNanos;
    private long maxLatencyNanos;

    public void setSlowThresholdMillis(long millis) {
        this.slowThresholdMillis = Math.max(0, millis);
    }

    public long slowThresholdMillis() {
        return slowThresholdMillis;
    }

    public synchronized void recordWrite(long points, long batches, long nanos) {
        writes++;
        this.batches += batches;
        pointsWritten += points;
        finish(nanos, "WRITE", true, null);
    }

    public synchronized void recordQuery(long nanos, String detail) {
        recordQuery(nanos, detail, 0, 0);
    }

    public synchronized void recordQuery(long nanos, String detail, long scanned, long returned) {
        queries++;
        scannedPoints += scanned;
        returnedPoints += returned;
        finish(nanos, detail == null ? "QUERY" : detail, true, null);
    }

    public synchronized void recordError(long nanos, String op, Throwable error) {
        errors++;
        finish(nanos, op == null ? "ERROR" : op, false, error == null ? null : error.getMessage());
    }

    public synchronized void recordFlush(long nanos) {
        flushes++;
        flushTimeMillis += nanos / 1_000_000L;
    }

    public synchronized void recordAutoFlush(long nanos) {
        autoFlushes++;
        flushes++;
        flushTimeMillis += nanos / 1_000_000L;
    }

    public synchronized void recordDelete(long removed) {
        deletes += removed;
    }

    public synchronized void recordDedupe(long n) {
        if (n > 0) dedupedPoints += n;
    }

    public synchronized void addWalBytes(long bytes) {
        if (bytes > 0) walBytes += bytes;
    }

    public synchronized void recordManifestCommit(long n) {
        if (n > 0) manifestCommits += n;
    }

    public synchronized void recordBlockLoad() {
        blocksLoaded++;
    }

    public synchronized void recordBlockSkipped() {
        blocksSkipped++;
    }

    public synchronized void recordSegmentPruned() {
        segmentsPruned++;
    }

    public synchronized void recordBackgroundMaintenance(long nanos) {
        backgroundCompactions++;
        backgroundCompactionTimeMillis += nanos / 1_000_000L;
    }

    private void finish(long nanos, String op, boolean success, String error) {
        totalLatencyNanos += nanos;
        if (nanos > maxLatencyNanos) maxLatencyNanos = nanos;
        double ms = nanos / 1_000_000.0;
        if (ms >= slowThresholdMillis) {
            slowCount++;
            if (slowOps.size() >= SLOW_OP_CAPACITY) slowOps.pollFirst();
            String shortOp = op.length() > 500 ? op.substring(0, 500) + "..." : op;
            slowOps.addLast(new SlowOp(System.currentTimeMillis(), shortOp, ms, success, error));
        }
    }

    public synchronized List<SlowOp> slowOps() {
        return List.copyOf(slowOps);
    }

    public synchronized long statements() {
        return writes + queries;
    }

    public synchronized long errors() {
        return errors;
    }

    public synchronized long walBytes() {
        return walBytes;
    }

    public synchronized double averageLatencyMillis() {
        long n = writes + queries;
        return n == 0 ? 0.0 : totalLatencyNanos / 1_000_000.0 / n;
    }

    public synchronized Map<String, Object> snapshot() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("uptime_ms", (System.nanoTime() - startNanos) / 1_000_000L);
        m.put("writes_total", writes);
        m.put("batches_total", batches);
        m.put("points_written_total", pointsWritten);
        m.put("queries_total", queries);
        m.put("errors_total", errors);
        m.put("slow_ops_total", slowCount);
        m.put("slow_op_threshold_ms", slowThresholdMillis);
        m.put("flushes_total", flushes);
        m.put("auto_flushes_total", autoFlushes);
        m.put("flush_time_ms", flushTimeMillis);
        m.put("deletes_total", deletes);
        m.put("points_deduped_total", dedupedPoints);
        m.put("wal_bytes_total", walBytes);
        m.put("manifest_commits_total", manifestCommits);
        m.put("query_scanned_points_total", scannedPoints);
        m.put("query_returned_points_total", returnedPoints);
        m.put("segment_blocks_loaded_total", blocksLoaded);
        m.put("segment_blocks_skipped_total", blocksSkipped);
        m.put("segments_pruned_total", segmentsPruned);
        m.put("background_compactions_total", backgroundCompactions);
        m.put("background_compaction_time_ms", backgroundCompactionTimeMillis);
        m.put("latency_total_ms", Math.round(totalLatencyNanos / 1_000_000.0 * 1000.0) / 1000.0);
        m.put("latency_avg_ms", Math.round(averageLatencyMillis() * 1000.0) / 1000.0);
        m.put("latency_max_ms", Math.round(maxLatencyNanos / 1_000_000.0 * 1000.0) / 1000.0);
        return m;
    }

    public String prometheusText(Map<String, Object> tsSnapshot) {
        Map<String, Object> m = new LinkedHashMap<>(snapshot());
        if (tsSnapshot != null) m.putAll(tsSnapshot);
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, Object> e : m.entrySet()) {
            sb.append("ztsdb_").append(e.getKey());
            Object v = e.getValue();
            if (v instanceof Number || v instanceof Boolean) {
                sb.append(' ').append(v instanceof Boolean b ? (b ? 1 : 0) : v).append('\n');
            } else {
                sb.append("_info{value=\"").append(String.valueOf(v).replace("\\", "\\\\").replace("\"", "\\\"")).append("\"} 1\n");
            }
        }
        sb.append("ztsdb_slow_ops_cached ").append(slowOps().size()).append('\n');
        return sb.toString();
    }

    public synchronized List<Map<String, Object>> slowOpRows() {
        List<Map<String, Object>> rows = new ArrayList<>();
        for (SlowOp q : slowOps) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("timestamp", q.timestampMillis());
            m.put("duration_ms", q.durationMs());
            m.put("success", q.success());
            m.put("op", q.op());
            m.put("error", q.error());
            rows.add(m);
        }
        return rows;
    }
}
