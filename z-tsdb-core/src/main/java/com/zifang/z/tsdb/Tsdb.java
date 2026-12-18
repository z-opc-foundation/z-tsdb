package com.zifang.z.tsdb;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Predicate;

/**
 * 内嵌时序数据库入口。
 */
public final class Tsdb implements AutoCloseable {
    public static final long DEFAULT_PARTITION_MILLIS = 3_600_000L;

    private final TsStorage storage;
    private final long partitionMillis;
    private final Map<String, MeasurementData> measurements = new LinkedHashMap<>();
    private final TsMetrics metrics = new TsMetrics();
    private long retentionMillis = -1;
    private boolean closed;

    private static final class SegRef {
        final Path path;
        final List<RawPoint> points;

        SegRef(Path path, List<RawPoint> points) {
            this.path = path;
            this.points = points;
        }
    }

    private static final class PartitionData {
        final List<RawPoint> memory = new ArrayList<>();
        final List<SegRef> segments = new ArrayList<>();
    }

    private static final class MeasurementData {
        final String name;
        final MeasurementSchema schema;
        final TreeMap<Long, PartitionData> partitions = new TreeMap<>();
        final Map<String, Map<String, Set<Long>>> tagIndex = new HashMap<>();

        MeasurementData(String name) {
            this.name = name;
            this.schema = new MeasurementSchema(name);
        }

        void index(long partitionStart, RawPoint p) {
            for (Map.Entry<String, String> e : p.tags().entrySet()) {
                tagIndex.computeIfAbsent(e.getKey(), k -> new HashMap<>())
                        .computeIfAbsent(e.getValue(), v -> new HashSet<>())
                        .add(partitionStart);
            }
        }

        Set<Long> candidatePartitions(Map<String, String> filters) {
            if (filters == null || filters.isEmpty()) return null;
            Set<Long> result = null;
            for (Map.Entry<String, String> e : filters.entrySet()) {
                Map<String, Set<Long>> byValue = tagIndex.get(e.getKey());
                if (byValue == null) return Set.of();
                Set<Long> part = byValue.get(e.getValue());
                if (part == null) return Set.of();
                if (result == null) result = new HashSet<>(part);
                else result.retainAll(part);
                if (result.isEmpty()) return result;
            }
            return result;
        }

        void rebuildTagIndex() {
            tagIndex.clear();
            for (Map.Entry<Long, PartitionData> pe : partitions.entrySet()) {
                long start = pe.getKey();
                PartitionData pd = pe.getValue();
                for (RawPoint p : pd.memory) index(start, p);
                for (SegRef s : pd.segments) {
                    for (RawPoint p : s.points) index(start, p);
                }
            }
        }
    }

    private Tsdb(TsStorage storage, long partitionMillis) {
        if (partitionMillis <= 0) throw new ZTsdbException("partitionMillis 必须大于 0");
        this.storage = storage;
        this.partitionMillis = partitionMillis;
        load();
    }

    public static Tsdb open(Path dir) {
        return open(dir, DEFAULT_PARTITION_MILLIS, false);
    }

    public static Tsdb open(Path dir, long partitionMillis) {
        return open(dir, partitionMillis, false);
    }

    public static Tsdb open(Path dir, long partitionMillis, boolean sync) {
        return new Tsdb(new TsStorage(dir, false, sync), partitionMillis);
    }

    public static Tsdb inMemory() {
        return inMemory(DEFAULT_PARTITION_MILLIS);
    }

    public static Tsdb inMemory(long partitionMillis) {
        return new Tsdb(new TsStorage(null, true, false), partitionMillis);
    }

    private void load() {
        for (TsStorage.SegmentFileData sf : storage.loadSegments()) {
            if (sf.points().isEmpty()) {
                storage.deleteSegment(sf.path());
                continue;
            }
            MeasurementData md = measurements.computeIfAbsent(sf.measurement(), MeasurementData::new);
            registerSchema(md, sf.points());
            PartitionData pd = md.partitions.computeIfAbsent(sf.partitionStart(), k -> new PartitionData());
            List<RawPoint> pts = new ArrayList<>(sf.points());
            pd.segments.add(new SegRef(sf.path(), pts));
            for (RawPoint p : pts) md.index(sf.partitionStart(), p);
        }
        for (TsStorage.Entry e : storage.loadWal()) {
            MeasurementData md = measurements.computeIfAbsent(e.measurement(), MeasurementData::new);
            registerSchema(md, List.of(e.point()));
            long start = partitionStart(e.point().timestamp());
            PartitionData pd = md.partitions.computeIfAbsent(start, k -> new PartitionData());
            pd.memory.add(e.point());
            md.index(start, e.point());
        }
    }

    private static void registerSchema(MeasurementData md, List<RawPoint> points) {
        for (RawPoint p : points) {
            for (Map.Entry<String, Object> f : p.fields().entrySet()) {
                md.schema.registerField(f.getKey(), FieldType.infer(f.getValue()));
            }
        }
    }

    private long partitionStart(long ts) {
        return Math.floorDiv(ts, partitionMillis) * partitionMillis;
    }

    public TsMetrics metrics() {
        return metrics;
    }

    public synchronized Map<String, Object> metricsSnapshot() {
        Map<String, Object> m = new LinkedHashMap<>(metrics.snapshot());
        long partitions = 0, segments = 0, memoryPoints = 0, diskPoints = 0, segmentBytes = 0;
        for (MeasurementData md : measurements.values()) {
            for (PartitionData pd : md.partitions.values()) {
                partitions++;
                memoryPoints += pd.memory.size();
                for (SegRef seg : pd.segments) {
                    segments++;
                    diskPoints += seg.points.size();
                    if (!storage.inMemory() && seg.path != null) {
                        try {
                            segmentBytes += Files.size(seg.path);
                        } catch (IOException ignored) {
                        }
                    }
                }
            }
        }
        m.put("measurements", (long) measurements.size());
        m.put("partitions", partitions);
        m.put("segments", segments);
        m.put("memory_points", memoryPoints);
        m.put("disk_points", diskPoints);
        m.put("points", memoryPoints + diskPoints);
        m.put("segment_bytes", segmentBytes);
        m.put("retention_millis", retentionMillis);
        m.put("in_memory", storage.inMemory());
        return Collections.unmodifiableMap(m);
    }

    public synchronized String prometheusMetrics() {
        return metrics.prometheusText(metricsSnapshot());
    }

    public synchronized void write(String measurement, long timestamp, Map<String, String> tags, Map<String, Object> fields) {
        ensureOpen();
        long startNanos = System.nanoTime();
        String op = "WRITE " + measurement;
        try {
            writeBatchInternal(List.of(new WritePoint(measurement, timestamp, tags, fields)));
            metrics.recordWrite(1, 1, System.nanoTime() - startNanos);
        } catch (RuntimeException e) {
            metrics.recordError(System.nanoTime() - startNanos, op, e);
            throw e;
        }
    }

    public synchronized void writeBatch(List<WritePoint> batch) {
        ensureOpen();
        long startNanos = System.nanoTime();
        String op = "WRITE_BATCH";
        try {
            int count = writeBatchInternal(batch);
            if (count > 0) metrics.recordWrite(count, 1, System.nanoTime() - startNanos);
        } catch (RuntimeException e) {
            metrics.recordError(System.nanoTime() - startNanos, op, e);
            throw e;
        }
    }

    private int writeBatchInternal(List<WritePoint> batch) {
        ensureOpen();
        if (batch == null || batch.isEmpty()) return 0;
        List<TsStorage.Entry> entries = new ArrayList<>(batch.size());
        Map<String, Map<String, FieldType>> inferred = new LinkedHashMap<>();
        for (WritePoint wp : batch) {
            if (wp == null) throw new ZTsdbException("写入点为 null");
            String m = wp.measurement();
            MeasurementData existing = measurements.get(m);
            Map<String, Object> normalizedFields = new LinkedHashMap<>();
            for (Map.Entry<String, Object> fe : wp.fields().entrySet()) {
                String field = fe.getKey();
                if (field == null) throw new ZTsdbException("字段名不能为 null");
                FieldType type = FieldType.infer(fe.getValue());
                FieldType known = existing != null ? existing.schema.fieldType(field) : null;
                if (known == null) {
                    Map<String, FieldType> batchTypes = inferred.computeIfAbsent(m, k -> new LinkedHashMap<>());
                    FieldType batchKnown = batchTypes.get(field);
                    if (batchKnown == null) {
                        batchTypes.put(field, type);
                        known = type;
                    } else {
                        known = batchKnown;
                    }
                }
                if (known != type) {
                    throw new ZTsdbException("字段类型冲突: " + m + "." + field + " 已为 " + known + "，写入 " + type);
                }
                normalizedFields.put(field, type.normalize(fe.getValue()));
            }
            Map<String, String> tags = new LinkedHashMap<>();
            for (Map.Entry<String, String> te : wp.tags().entrySet()) {
                tags.put(te.getKey(), te.getValue());
            }
            RawPoint point = new RawPoint(wp.timestamp(), tags, normalizedFields);
            entries.add(new TsStorage.Entry(m, point));
        }
        metrics.addWalBytes(storage.appendWal(entries));
        for (TsStorage.Entry e : entries) {
            RawPoint p = e.point();
            MeasurementData md = measurements.computeIfAbsent(e.measurement(), MeasurementData::new);
            for (Map.Entry<String, Object> f : p.fields().entrySet()) {
                md.schema.registerField(f.getKey(), FieldType.infer(f.getValue()));
            }
            long start = partitionStart(p.timestamp());
            PartitionData pd = md.partitions.computeIfAbsent(start, k -> new PartitionData());
            pd.memory.add(p);
            md.index(start, p);
        }
        return entries.size();
    }

    public synchronized List<RawPoint> queryRaw(String measurement, long from, long to, Map<String, String> tagFilters) {
        long startNanos = System.nanoTime();
        String op = "QUERY_RAW " + measurement;
        try {
            List<RawPoint> result = queryRawInternal(measurement, from, to, tagFilters);
            metrics.recordQuery(System.nanoTime() - startNanos, op);
            return result;
        } catch (RuntimeException e) {
            metrics.recordError(System.nanoTime() - startNanos, op, e);
            throw e;
        }
    }

    private List<RawPoint> queryRawInternal(String measurement, long from, long to, Map<String, String> tagFilters) {
        ensureOpen();
        MeasurementData md = measurements.get(measurement);
        if (md == null) return List.of();
        return collectPoints(md, from, to, tagFilters);
    }

    public synchronized long count(String measurement, long from, long to, Map<String, String> tagFilters) {
        return queryRaw(measurement, from, to, tagFilters).size();
    }

    public synchronized Optional<RawPoint> latest(String measurement, long from, long to, Map<String, String> tagFilters) {
        List<RawPoint> points = queryRaw(measurement, from, to, tagFilters);
        return points.isEmpty() ? Optional.empty() : Optional.of(points.get(points.size() - 1));
    }

    public synchronized Optional<RawPoint> latest(String measurement, Map<String, String> tagFilters) {
        return latest(measurement, Long.MIN_VALUE, Long.MAX_VALUE, tagFilters);
    }

    private List<RawPoint> collectPoints(MeasurementData md, long from, long to, Map<String, String> tagFilters) {
        List<RawPoint> result = new ArrayList<>();
        Set<Long> candidates = md.candidatePartitions(tagFilters);
        if (candidates != null && candidates.isEmpty()) return result;
        for (Map.Entry<Long, PartitionData> pe : md.partitions.entrySet()) {
            long start = pe.getKey();
            if (start >= to) continue;
            if (from != Long.MIN_VALUE && start + partitionMillis <= from) continue;
            if (candidates != null && !candidates.contains(start)) continue;
            PartitionData pd = pe.getValue();
            for (RawPoint p : pd.memory) {
                if (matches(p, from, to, tagFilters)) result.add(p);
            }
            for (SegRef s : pd.segments) {
                for (RawPoint p : s.points) {
                    if (matches(p, from, to, tagFilters)) result.add(p);
                }
            }
        }
        result.sort(Comparator.comparingLong(RawPoint::timestamp));
        return result;
    }

    private static boolean matches(RawPoint p, long from, long to, Map<String, String> tagFilters) {
        if (p.timestamp() < from || p.timestamp() >= to) return false;
        if (tagFilters != null) {
            for (Map.Entry<String, String> f : tagFilters.entrySet()) {
                if (!Objects.equals(p.tags().get(f.getKey()), f.getValue())) return false;
            }
        }
        return true;
    }

    public synchronized TsResult query(TsQuery q) {
        long startNanos = System.nanoTime();
        String op = "QUERY " + (q == null ? "null" : q.measurement() + "." + q.field());
        try {
            TsResult result = queryInternal(q);
            metrics.recordQuery(System.nanoTime() - startNanos, op);
            return result;
        } catch (RuntimeException e) {
            metrics.recordError(System.nanoTime() - startNanos, op, e);
            throw e;
        }
    }

    private TsResult queryInternal(TsQuery q) {
        ensureOpen();
        if (q == null) throw new ZTsdbException("查询不能为空");
        if (q.field() == null || q.field().isBlank()) throw new ZTsdbException("聚合查询必须指定 field");
        MeasurementData md = measurements.get(q.measurement());
        if (md == null) return new TsResult(List.of());
        FieldType type = md.schema.fieldType(q.field());
        if (type == null) throw new ZTsdbException("字段不存在: " + q.measurement() + "." + q.field());
        if (q.agg() != TsQuery.Agg.COUNT && type != FieldType.DOUBLE && type != FieldType.LONG) {
            throw new ZTsdbException("聚合 " + q.agg() + " 需要数值字段: " + q.field());
        }
        List<RawPoint> points = collectPoints(md, q.from(), q.to(), q.tagFilters());
        Map<String, Map<String, String>> groupTags = new LinkedHashMap<>();
        Map<String, Map<Long, List<Sample>>> grouped = new LinkedHashMap<>();
        long interval = q.intervalMillis();
        for (RawPoint p : points) {
            Object raw = p.field(q.field());
            if (raw == null) continue;
            String groupKey;
            Map<String, String> tagsForSeries;
            if (q.groupBy().isEmpty()) {
                groupKey = "";
                tagsForSeries = Map.of();
            } else {
                StringBuilder sb = new StringBuilder();
                tagsForSeries = new LinkedHashMap<>();
                for (String k : q.groupBy()) {
                    String v = p.tags().getOrDefault(k, "");
                    tagsForSeries.put(k, v);
                    sb.append(k).append('\u0001').append(v).append('\u0002');
                }
                groupKey = sb.toString();
            }
            long bucketStart = interval > 0 ? Math.floorDiv(p.timestamp(), interval) * interval : 0L;
            double value = type == FieldType.DOUBLE ? ((Number) raw).doubleValue()
                    : type == FieldType.LONG ? ((Number) raw).longValue() : 0.0;
            groupTags.putIfAbsent(groupKey, tagsForSeries);
            grouped.computeIfAbsent(groupKey, k -> new LinkedHashMap<>())
                    .computeIfAbsent(bucketStart, b -> new ArrayList<>())
                    .add(new Sample(p.timestamp(), value));
        }
        List<TsResult.Series> seriesList = new ArrayList<>();
        List<String> groupKeys = new ArrayList<>(grouped.keySet());
        groupKeys.sort(String::compareTo);
        for (String gk : groupKeys) {
            Map<Long, List<Sample>> buckets = grouped.get(gk);
            List<Long> tsKeys = new ArrayList<>(buckets.keySet());
            tsKeys.sort(Long::compareTo);
            List<TsResult.Bucket> out = new ArrayList<>();
            for (Long bs : tsKeys) {
                List<Sample> samples = buckets.get(bs);
                samples.sort(Comparator.comparingLong(Sample::timestamp));
                out.add(aggregate(q.agg(), bs, samples));
            }
            if (q.limit() > 0 && out.size() > q.limit()) out = new ArrayList<>(out.subList(0, q.limit()));
            seriesList.add(new TsResult.Series(groupTags.get(gk), out));
        }
        return new TsResult(seriesList);
    }

    private record Sample(long timestamp, double value) {}

    private static TsResult.Bucket aggregate(TsQuery.Agg agg, long bucketStart, List<Sample> samples) {
        int n = samples.size();
        long count = n;
        double value;
        switch (agg) {
            case COUNT -> value = n;
            case SUM -> {
                double s = 0;
                for (Sample x : samples) s += x.value();
                value = s;
            }
            case AVG -> {
                double s = 0;
                for (Sample x : samples) s += x.value();
                value = n == 0 ? 0 : s / n;
            }
            case MIN -> {
                double m = Double.POSITIVE_INFINITY;
                for (Sample x : samples) if (x.value() < m) m = x.value();
                value = m;
            }
            case MAX -> {
                double m = Double.NEGATIVE_INFINITY;
                for (Sample x : samples) if (x.value() > m) m = x.value();
                value = m;
            }
            case FIRST -> value = samples.get(0).value();
            case LAST -> value = samples.get(n - 1).value();
            default -> throw new ZTsdbException("未知聚合: " + agg);
        }
        return new TsResult.Bucket(bucketStart, value, count);
    }

    /**
     * 将内存中的点与已有段合并为一个新的列式段文件，清理旧段并截断 WAL。
     */
    public synchronized void flush() {
        long startNanos = System.nanoTime();
        try {
            flushInternal();
            metrics.recordFlush(System.nanoTime() - startNanos);
        } catch (RuntimeException e) {
            metrics.recordError(System.nanoTime() - startNanos, "FLUSH", e);
            throw e;
        }
    }

    public synchronized void compact() {
        flush();
    }

    private void flushInternal() {
        ensureOpen();
        if (storage.inMemory()) return;
        for (MeasurementData md : measurements.values()) {
            for (Map.Entry<Long, PartitionData> pe : md.partitions.entrySet()) {
                long start = pe.getKey();
                PartitionData pd = pe.getValue();
                if (pd.memory.isEmpty()) continue;
                List<RawPoint> all = new ArrayList<>();
                for (SegRef s : pd.segments) all.addAll(s.points);
                all.addAll(pd.memory);
                all.sort(Comparator.comparingLong(RawPoint::timestamp));
                Map<String, FieldType> schemaCopy = new LinkedHashMap<>(md.schema.fields());
                Path newPath = storage.writeSegment(md.name, start, all, schemaCopy);
                for (SegRef old : pd.segments) storage.deleteSegment(old.path);
                pd.segments.clear();
                pd.segments.add(new SegRef(newPath, all));
                pd.memory.clear();
            }
        }
        storage.truncateWal();
    }

    public synchronized void deleteBefore(long cutoff) {
        deleteMatching(null, p -> p.timestamp() < cutoff);
    }

    public synchronized void deleteRange(String measurement, long from, long to) {
        if (measurement == null || measurement.isBlank()) throw new ZTsdbException("measurement 不能为空");
        deleteMatching(measurement, p -> p.timestamp() >= from && p.timestamp() < to);
    }

    private void deleteMatching(String measurement, Predicate<RawPoint> remove) {
        ensureOpen();
        long removedCount = 0;
        boolean anyChanged = false;
        for (MeasurementData md : measurements.values()) {
            if (measurement != null && !md.name.equals(measurement)) continue;
            boolean changed = false;
            List<Long> emptyPartitions = new ArrayList<>();
            for (Map.Entry<Long, PartitionData> pe : md.partitions.entrySet()) {
                long start = pe.getKey();
                PartitionData pd = pe.getValue();
                int beforeMemory = pd.memory.size();
                pd.memory.removeIf(remove);
                int removedMemory = beforeMemory - pd.memory.size();
                if (removedMemory > 0) {
                    changed = true;
                    removedCount += removedMemory;
                }
                List<SegRef> keptSegs = new ArrayList<>();
                for (SegRef seg : pd.segments) {
                    List<RawPoint> remaining = new ArrayList<>();
                    for (RawPoint p : seg.points) if (!remove.test(p)) remaining.add(p);
                    if (remaining.size() == seg.points.size()) {
                        keptSegs.add(seg);
                    } else {
                        changed = true;
                        removedCount += seg.points.size() - remaining.size();
                        if (remaining.isEmpty()) {
                            storage.deleteSegment(seg.path);
                        } else {
                            remaining.sort(Comparator.comparingLong(RawPoint::timestamp));
                            Map<String, FieldType> schemaCopy = new LinkedHashMap<>(md.schema.fields());
                            Path newPath = storage.writeSegment(md.name, start, remaining, schemaCopy);
                            storage.deleteSegment(seg.path);
                            keptSegs.add(new SegRef(newPath, remaining));
                        }
                    }
                }
                pd.segments.clear();
                pd.segments.addAll(keptSegs);
                if (pd.memory.isEmpty() && pd.segments.isEmpty()) emptyPartitions.add(start);
            }
            for (Long s : emptyPartitions) md.partitions.remove(s);
            if (changed) {
                md.rebuildTagIndex();
                anyChanged = true;
            }
        }
        if (removedCount > 0) metrics.recordDelete(removedCount);
        if (storage.inMemory() || !anyChanged) return;
        // 落盘并清空 WAL，保证已删除数据不会在重开后从 WAL 复活
        flush();
    }

    public synchronized void deleteMeasurement(String measurement) {
        ensureOpen();
        if (measurement == null || measurement.isBlank()) throw new ZTsdbException("measurement 不能为空");
        MeasurementData md = measurements.remove(measurement);
        if (md == null) return;
        long removed = 0;
        for (PartitionData pd : md.partitions.values()) {
            removed += pd.memory.size();
            for (SegRef seg : pd.segments) {
                removed += seg.points.size();
                storage.deleteSegment(seg.path);
            }
        }
        metrics.recordDelete(removed);
        if (!storage.inMemory()) flushInternal();
    }

    public synchronized Set<String> tagKeys(String measurement) {
        ensureOpen();
        MeasurementData md = measurements.get(measurement);
        if (md == null) return Set.of();
        List<String> keys = new ArrayList<>(md.tagIndex.keySet());
        Collections.sort(keys);
        return Collections.unmodifiableSet(new LinkedHashSet<>(keys));
    }

    public synchronized Set<String> tagValues(String measurement, String tagKey) {
        ensureOpen();
        MeasurementData md = measurements.get(measurement);
        if (md == null || tagKey == null) return Set.of();
        Map<String, Set<Long>> byValue = md.tagIndex.get(tagKey);
        if (byValue == null) return Set.of();
        List<String> values = new ArrayList<>(byValue.keySet());
        Collections.sort(values);
        return Collections.unmodifiableSet(new LinkedHashSet<>(values));
    }

    public synchronized void setRetention(long millis) {
        if (millis < 0) throw new ZTsdbException("retention 不能为负数");
        this.retentionMillis = millis;
    }

    public synchronized void applyRetention(long nowMillis) {
        ensureOpen();
        if (retentionMillis <= 0) return;
        deleteBefore(nowMillis - retentionMillis);
    }

    public long retentionMillis() {
        return retentionMillis;
    }

    public synchronized Set<String> measurements() {
        ensureOpen();
        return Collections.unmodifiableSet(new LinkedHashSet<>(measurements.keySet()));
    }

    public synchronized MeasurementSchema schema(String measurement) {
        ensureOpen();
        MeasurementData md = measurements.get(measurement);
        return md == null ? null : md.schema;
    }

    public long partitionMillis() {
        return partitionMillis;
    }

    private void ensureOpen() {
        if (closed) throw new ZTsdbException("Tsdb 已关闭");
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        try {
            flushInternal();
        } finally {
            closed = true;
        }
    }
}
