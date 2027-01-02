package com.zifang.z.tsdb;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Predicate;

/**
 * 内嵌时序数据库入口。
 *
 * <p>结构：内存分区（按 partitionMillis 切分、每分区内按 (序列, 时间戳) 去重）+ 不可变列式段；
 * 持久化由 manifest（提交点）+ WAL（预写日志）+ 段文件组成；读写通过读写锁并发，写/维护操作串行。</p>
 */
public final class Tsdb implements AutoCloseable {
    public static final long DEFAULT_PARTITION_MILLIS = 3_600_000L;

    private final TsStorage storage;
    private final long partitionMillis;
    private final ReentrantReadWriteLock rw = new ReentrantReadWriteLock();
    private final Map<String, MeasurementData> measurements = new LinkedHashMap<>();
    private final TsMetrics metrics = new TsMetrics();
    private final long maxMemoryPoints;
    private final long maxWalBytes;
    private volatile long retentionMillis = -1;
    private boolean closed;
    private TsStorage.ManifestData manifest;

    private record PointKey(long timestamp, String seriesKey) {}

    private record Collected(List<RawPoint> points, long scanned) {}

    private static final class SegRef {
        final Path path;
        List<RawPoint> points;
        long minTs;
        long maxTs;

        SegRef(Path path, List<RawPoint> points) {
            this.path = path;
            this.points = points;
            updateStats();
        }

        void updateStats() {
            if (points.isEmpty()) {
                minTs = Long.MAX_VALUE;
                maxTs = Long.MIN_VALUE;
                return;
            }
            long mn = Long.MAX_VALUE;
            long mx = Long.MIN_VALUE;
            for (RawPoint p : points) {
                if (p.timestamp() < mn) mn = p.timestamp();
                if (p.timestamp() > mx) mx = p.timestamp();
            }
            minTs = mn;
            maxTs = mx;
        }
    }

    private static final class PartitionData {
        final LinkedHashMap<PointKey, RawPoint> memory = new LinkedHashMap<>();
        final List<SegRef> segments = new ArrayList<>();
        boolean dirty;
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

        /** 用等值匹配器做分区裁剪；没有等值匹配器时返回 null（表示全扫）。 */
        Set<Long> candidatePartitions(List<TagMatcher> matchers) {
            if (matchers == null || matchers.isEmpty()) return null;
            Set<Long> result = null;
            for (TagMatcher m : matchers) {
                if (m == null || !m.isEquality()) continue;
                Map<String, Set<Long>> byValue = tagIndex.get(m.key());
                if (byValue == null) return Set.of();
                Set<Long> part = byValue.get(m.value());
                if (part == null) return Set.of();
                if (result == null) result = new HashSet<>(part);
                else {
                    result.retainAll(part);
                    if (result.isEmpty()) return result;
                }
            }
            return result;
        }

        void rebuildTagIndex() {
            tagIndex.clear();
            for (Map.Entry<Long, PartitionData> pe : partitions.entrySet()) {
                long start = pe.getKey();
                PartitionData pd = pe.getValue();
                for (RawPoint p : pd.memory.values()) index(start, p);
                for (SegRef s : pd.segments) {
                    for (RawPoint p : s.points) index(start, p);
                }
            }
        }
    }

    // ------------------------------------------------------------------ lifecycle

    private Tsdb(TsdbOptions options) {
        if (options == null) throw new ZTsdbException("options 不能为空");
        TsStorage created = new TsStorage(options.dir(), options.inMemory(), options.sync(), options.exclusiveLock());
        this.storage = created;
        boolean ok = false;
        try {
            TsStorage.ManifestData mf = storage.readManifest();
            long pm;
            long ret;
            if (mf != null) {
                if (options.partitionMillis() > 0 && options.partitionMillis() != mf.partitionMillis()) {
                    throw new ZTsdbException("partitionMillis 与目录内既有数据不一致: 已存 " + mf.partitionMillis()
                            + "，请求 " + options.partitionMillis());
                }
                pm = mf.partitionMillis();
                ret = options.retentionMillis() >= 0 ? options.retentionMillis() : mf.retentionMillis();
            } else {
                pm = options.partitionMillis() > 0 ? options.partitionMillis() : DEFAULT_PARTITION_MILLIS;
                ret = options.retentionMillis();
            }
            this.partitionMillis = pm;
            this.retentionMillis = ret;
            this.maxMemoryPoints = options.maxMemoryPoints();
            this.maxWalBytes = options.maxWalBytes();
            load(mf);
            if (!storage.inMemory()) {
                boolean needWrite = manifest == null
                        || manifest.partitionMillis() != partitionMillis
                        || manifest.retentionMillis() != retentionMillis;
                if (needWrite) {
                    manifest = buildManifest(manifest == null ? 0 : manifest.walOffset());
                    storage.writeManifest(manifest);
                }
            }
            ok = true;
        } finally {
            if (!ok) storage.close();
        }
    }

    public static Tsdb open(Path dir) {
        return new Tsdb(TsdbOptions.builder(dir).build());
    }

    public static Tsdb open(Path dir, long partitionMillis) {
        if (partitionMillis <= 0) throw new ZTsdbException("partitionMillis 必须大于 0");
        return new Tsdb(TsdbOptions.builder(dir).partitionMillis(partitionMillis).build());
    }

    public static Tsdb open(Path dir, long partitionMillis, boolean sync) {
        if (partitionMillis <= 0) throw new ZTsdbException("partitionMillis 必须大于 0");
        return new Tsdb(TsdbOptions.builder(dir).partitionMillis(partitionMillis).sync(sync).build());
    }

    public static Tsdb open(TsdbOptions options) {
        return new Tsdb(options);
    }

    public static Tsdb inMemory() {
        return inMemory(DEFAULT_PARTITION_MILLIS);
    }

    public static Tsdb inMemory(long partitionMillis) {
        if (partitionMillis <= 0) throw new ZTsdbException("partitionMillis 必须大于 0");
        return new Tsdb(TsdbOptions.inMemoryBuilder().partitionMillis(partitionMillis).build());
    }

    private void load(TsStorage.ManifestData mf) {
        if (storage.inMemory()) {
            this.manifest = null;
            return;
        }
        if (mf != null) {
            storage.setNextSegmentSeq(mf.nextSegmentSeq());
            Set<String> live = new HashSet<>();
            for (TsStorage.SegmentMeta meta : mf.segments()) {
                live.add(meta.fileName());
                Path p = storage.segmentPath(meta.fileName());
                SegmentCodec.Decoded d;
                try {
                    d = storage.readSegment(p);
                } catch (RuntimeException e) {
                    throw new ZTsdbException("加载段文件失败 " + meta.fileName() + ": " + e.getMessage(), e);
                }
                if (!d.measurement().equals(meta.measurement()) || d.partitionStart() != meta.partitionStart()
                        || d.points().size() != meta.pointCount()) {
                    throw new ZTsdbException("段文件与 manifest 不一致: " + meta.fileName());
                }
                addSegment(meta.measurement(), meta.partitionStart(), p, d.points());
            }
            storage.cleanupSegments(live);
            long walSize = storage.walSize();
            long offset = mf.walOffset();
            boolean fixOffset = false;
            if (walSize < offset) {
                offset = 0;
                fixOffset = true;
            }
            for (TsStorage.Entry e : storage.loadWalFrom(offset)) addWalEntry(e);
            this.manifest = fixOffset ? mf.withWalOffset(0) : mf;
            if (fixOffset) storage.writeManifest(manifest);
        } else {
            // 旧版目录（无 manifest）或全新目录：扫描段目录 + 从 0 重放 WAL，稍后在构造函数里补写 manifest
            for (TsStorage.LegacySegment ls : storage.loadLegacySegments()) {
                SegmentCodec.Decoded d = ls.decoded();
                addSegment(d.measurement(), d.partitionStart(), ls.path(), d.points());
            }
            for (TsStorage.Entry e : storage.loadWalFrom(0)) addWalEntry(e);
            this.manifest = null;
        }
    }

    private void addSegment(String measurement, long partitionStart, Path path, List<RawPoint> pts) {
        MeasurementData md = measurements.computeIfAbsent(measurement, MeasurementData::new);
        registerSchema(md, pts);
        PartitionData pd = md.partitions.computeIfAbsent(partitionStart, k -> new PartitionData());
        List<RawPoint> copy = new ArrayList<>(pts);
        pd.segments.add(new SegRef(path, copy));
        for (RawPoint p : copy) md.index(partitionStart, p);
    }

    private void addWalEntry(TsStorage.Entry e) {
        MeasurementData md = measurements.computeIfAbsent(e.measurement(), MeasurementData::new);
        RawPoint p = e.point();
        registerSchema(md, List.of(p));
        long start = partitionStart(p.timestamp());
        PartitionData pd = md.partitions.computeIfAbsent(start, k -> new PartitionData());
        pd.memory.put(new PointKey(p.timestamp(), p.seriesKey()), p);
        md.index(start, p);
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

    // ------------------------------------------------------------------ observability

    public TsMetrics metrics() {
        return metrics;
    }

    public Map<String, Object> metricsSnapshot() {
        Lock lock = rw.readLock();
        lock.lock();
        try {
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
            m.put("wal_file_bytes", storage.walSize());
            return Collections.unmodifiableMap(m);
        } finally {
            lock.unlock();
        }
    }

    public String prometheusMetrics() {
        return metrics.prometheusText(metricsSnapshot());
    }

    // ------------------------------------------------------------------ write path

    public void write(String measurement, long timestamp, Map<String, String> tags, Map<String, Object> fields) {
        long startNanos = System.nanoTime();
        String op = "WRITE " + measurement;
        Lock lock = rw.writeLock();
        lock.lock();
        try {
            ensureOpen();
            writeBatchInternal(List.of(new WritePoint(measurement, timestamp, tags, fields)));
            metrics.recordWrite(1, 1, System.nanoTime() - startNanos);
        } catch (RuntimeException e) {
            metrics.recordError(System.nanoTime() - startNanos, op, e);
            throw e;
        } finally {
            lock.unlock();
        }
    }

    public void writeBatch(List<WritePoint> batch) {
        long startNanos = System.nanoTime();
        String op = "WRITE_BATCH";
        Lock lock = rw.writeLock();
        lock.lock();
        try {
            ensureOpen();
            int count = writeBatchInternal(batch);
            if (count > 0) metrics.recordWrite(count, 1, System.nanoTime() - startNanos);
        } catch (RuntimeException e) {
            metrics.recordError(System.nanoTime() - startNanos, op, e);
            throw e;
        } finally {
            lock.unlock();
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
            applyToMemory(e.measurement(), e.point());
        }
        maybeAutoFlush();
        return entries.size();
    }

    private void applyToMemory(String measurement, RawPoint p) {
        MeasurementData md = measurements.computeIfAbsent(measurement, MeasurementData::new);
        for (Map.Entry<String, Object> f : p.fields().entrySet()) {
            md.schema.registerField(f.getKey(), FieldType.infer(f.getValue()));
        }
        long start = partitionStart(p.timestamp());
        PartitionData pd = md.partitions.computeIfAbsent(start, k -> new PartitionData());
        PointKey key = new PointKey(p.timestamp(), p.seriesKey());
        RawPoint previous = pd.memory.put(key, p);
        if (previous != null) metrics.recordDedupe(1);
        md.index(start, p);
    }

    private void maybeAutoFlush() {
        if (storage.inMemory()) return;
        if (maxMemoryPoints <= 0 && maxWalBytes <= 0) return;
        boolean trigger = false;
        if (maxMemoryPoints > 0 && memoryPointCount() >= maxMemoryPoints) trigger = true;
        else if (maxWalBytes > 0 && storage.walSize() >= maxWalBytes) trigger = true;
        if (!trigger) return;
        long t0 = System.nanoTime();
        flushInternal(null);
        metrics.recordAutoFlush(System.nanoTime() - t0);
    }

    private long memoryPointCount() {
        long n = 0;
        for (MeasurementData md : measurements.values()) {
            for (PartitionData pd : md.partitions.values()) n += pd.memory.size();
        }
        return n;
    }

    // ------------------------------------------------------------------ raw query

    public List<RawPoint> queryRaw(String measurement, long from, long to, Map<String, String> tagFilters) {
        return queryRaw(RawQuery.builder(measurement).range(from, to).tags(tagFilters).build());
    }

    public List<RawPoint> queryRaw(String measurement, long from, long to, Map<String, String> tagFilters,
                                   Predicate<RawPoint> pointPredicate) {
        return queryRaw(RawQuery.builder(measurement).range(from, to).tags(tagFilters).wherePoint(pointPredicate).build());
    }

    public List<RawPoint> queryRaw(RawQuery q) {
        if (q == null) throw new ZTsdbException("查询不能为空");
        long startNanos = System.nanoTime();
        String op = "QUERY_RAW " + q.measurement();
        Lock lock = rw.readLock();
        lock.lock();
        try {
            ensureOpen();
            Collected collected = queryRawCollected(q);
            List<RawPoint> result = collected.points();
            if (q.order() == RawQuery.Order.DESC) {
                result = new ArrayList<>(result);
                Collections.reverse(result);
            }
            result = slicePoints(result, q.offset(), q.limit());
            metrics.recordQuery(System.nanoTime() - startNanos, op, collected.scanned(), result.size());
            return result;
        } catch (RuntimeException e) {
            metrics.recordError(System.nanoTime() - startNanos, op, e);
            throw e;
        } finally {
            lock.unlock();
        }
    }

    private Collected queryRawCollected(RawQuery q) {
        MeasurementData md = measurements.get(q.measurement());
        if (md == null) return new Collected(List.of(), 0);
        return collectPoints(md, q.from(), q.to(), q.allTagMatchers(), q.fieldMatchers(), q.pointPredicate());
    }

    private static List<RawPoint> slicePoints(List<RawPoint> in, int offset, int limit) {
        int from = Math.min(offset, in.size());
        int to = limit > 0 ? Math.min(in.size(), from + limit) : in.size();
        if (from == 0 && to == in.size()) return in;
        return new ArrayList<>(in.subList(from, to));
    }

    public long count(String measurement, long from, long to, Map<String, String> tagFilters) {
        long startNanos = System.nanoTime();
        String op = "COUNT " + measurement;
        Lock lock = rw.readLock();
        lock.lock();
        try {
            ensureOpen();
            MeasurementData md = measurements.get(measurement);
            long result = 0;
            if (md != null) {
                List<TagMatcher> matchers = new ArrayList<>();
                if (tagFilters != null) {
                    for (Map.Entry<String, String> e : tagFilters.entrySet()) {
                        matchers.add(TagMatcher.eq(e.getKey(), e.getValue()));
                    }
                }
                result = countInternal(md, from, to, matchers, null);
            }
            metrics.recordQuery(System.nanoTime() - startNanos, op, result, 1);
            return result;
        } catch (RuntimeException e) {
            metrics.recordError(System.nanoTime() - startNanos, op, e);
            throw e;
        } finally {
            lock.unlock();
        }
    }

    private long countInternal(MeasurementData md, long from, long to, List<TagMatcher> tagMatchers,
                               List<FieldMatcher> fieldMatchers) {
        Set<Long> candidates = md.candidatePartitions(tagMatchers);
        if (candidates != null && candidates.isEmpty()) return 0;
        Set<PointKey> seen = new HashSet<>();
        for (Map.Entry<Long, PartitionData> pe : md.partitions.entrySet()) {
            long startTs = pe.getKey();
            if (startTs >= to) continue;
            if (from != Long.MIN_VALUE && startTs + partitionMillis <= from) continue;
            if (candidates != null && !candidates.contains(startTs)) continue;
            PartitionData pd = pe.getValue();
            for (SegRef s : pd.segments) {
                for (RawPoint p : s.points) {
                    if (matches(p, from, to, tagMatchers, fieldMatchers, null)) {
                        seen.add(new PointKey(p.timestamp(), p.seriesKey()));
                    }
                }
            }
            for (RawPoint p : pd.memory.values()) {
                if (matches(p, from, to, tagMatchers, fieldMatchers, null)) {
                    seen.add(new PointKey(p.timestamp(), p.seriesKey()));
                }
            }
        }
        return seen.size();
    }

    public Optional<RawPoint> latest(String measurement, long from, long to, Map<String, String> tagFilters) {
        long startNanos = System.nanoTime();
        String op = "LATEST " + measurement;
        Lock lock = rw.readLock();
        lock.lock();
        try {
            ensureOpen();
            MeasurementData md = measurements.get(measurement);
            RawPoint best = null;
            long scanned = 0;
            if (md != null) {
                List<TagMatcher> matchers = new ArrayList<>();
                if (tagFilters != null) {
                    for (Map.Entry<String, String> e : tagFilters.entrySet()) {
                        matchers.add(TagMatcher.eq(e.getKey(), e.getValue()));
                    }
                }
                Set<Long> candidates = md.candidatePartitions(matchers);
                if (candidates == null || !candidates.isEmpty()) {
                    for (Map.Entry<Long, PartitionData> pe : md.partitions.entrySet()) {
                        long startTs = pe.getKey();
                        if (startTs >= to) continue;
                        if (from != Long.MIN_VALUE && startTs + partitionMillis <= from) continue;
                        if (candidates != null && !candidates.contains(startTs)) continue;
                        PartitionData pd = pe.getValue();
                        for (SegRef s : pd.segments) {
                            for (RawPoint p : s.points) {
                                scanned++;
                                if (matches(p, from, to, matchers, null, null)
                                        && (best == null || p.timestamp() >= best.timestamp())) {
                                    best = p;
                                }
                            }
                        }
                        for (RawPoint p : pd.memory.values()) {
                            scanned++;
                            if (matches(p, from, to, matchers, null, null)
                                    && (best == null || p.timestamp() >= best.timestamp())) {
                                best = p;
                            }
                        }
                    }
                }
            }
            metrics.recordQuery(System.nanoTime() - startNanos, op, scanned, best == null ? 0 : 1);
            return Optional.ofNullable(best);
        } catch (RuntimeException e) {
            metrics.recordError(System.nanoTime() - startNanos, op, e);
            throw e;
        } finally {
            lock.unlock();
        }
    }

    public Optional<RawPoint> latest(String measurement, Map<String, String> tagFilters) {
        return latest(measurement, Long.MIN_VALUE, Long.MAX_VALUE, tagFilters);
    }

    private Collected collectPoints(MeasurementData md, long from, long to, List<TagMatcher> tagMatchers,
                                    List<FieldMatcher> fieldMatchers, Predicate<RawPoint> pointPredicate) {
        Set<Long> candidates = md.candidatePartitions(tagMatchers);
        if (candidates != null && candidates.isEmpty()) return new Collected(List.of(), 0);
        long scanned = 0;
        LinkedHashMap<PointKey, RawPoint> byKey = new LinkedHashMap<>();
        for (Map.Entry<Long, PartitionData> pe : md.partitions.entrySet()) {
            long startTs = pe.getKey();
            if (startTs >= to) continue;
            if (from != Long.MIN_VALUE && startTs + partitionMillis <= from) continue;
            if (candidates != null && !candidates.contains(startTs)) continue;
            PartitionData pd = pe.getValue();
            for (SegRef s : pd.segments) {
                for (RawPoint p : s.points) {
                    scanned++;
                    if (matches(p, from, to, tagMatchers, fieldMatchers, pointPredicate)) {
                        byKey.put(new PointKey(p.timestamp(), p.seriesKey()), p);
                    }
                }
            }
            // 内存点后写入，覆盖段内同 (序列, 时间戳) 的旧值（last-write-wins）
            for (RawPoint p : pd.memory.values()) {
                scanned++;
                if (matches(p, from, to, tagMatchers, fieldMatchers, pointPredicate)) {
                    byKey.put(new PointKey(p.timestamp(), p.seriesKey()), p);
                }
            }
        }
        List<RawPoint> result = new ArrayList<>(byKey.values());
        result.sort(Comparator.comparingLong(RawPoint::timestamp));
        return new Collected(result, scanned);
    }

    private static boolean matches(RawPoint p, long from, long to, List<TagMatcher> tagMatchers,
                                   List<FieldMatcher> fieldMatchers, Predicate<RawPoint> pointPredicate) {
        if (p.timestamp() < from || p.timestamp() >= to) return false;
        if (tagMatchers != null) {
            for (TagMatcher m : tagMatchers) {
                if (!m.matches(p)) return false;
            }
        }
        if (fieldMatchers != null) {
            for (FieldMatcher m : fieldMatchers) {
                if (!m.matches(p)) return false;
            }
        }
        if (pointPredicate != null && !pointPredicate.test(p)) return false;
        return true;
    }

    // ------------------------------------------------------------------ aggregate query

    public TsResult query(TsQuery q) {
        long startNanos = System.nanoTime();
        String op = "QUERY " + (q == null ? "null" : q.measurement() + "." + q.field());
        Lock lock = rw.readLock();
        lock.lock();
        try {
            ensureOpen();
            long[] scanned = new long[1];
            long[] buckets = new long[1];
            TsResult result = queryInternal(q, scanned, buckets);
            metrics.recordQuery(System.nanoTime() - startNanos, op, scanned[0], buckets[0]);
            return result;
        } catch (RuntimeException e) {
            metrics.recordError(System.nanoTime() - startNanos, op, e);
            throw e;
        } finally {
            lock.unlock();
        }
    }

    private TsResult queryInternal(TsQuery q, long[] scannedOut, long[] bucketsOut) {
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
        long interval = q.intervalMillis();
        Fill fill = q.fill();
        long offset = q.timeOffsetMillis();
        if (fill != Fill.NONE) {
            if (interval <= 0) throw new ZTsdbException("fill 需要指定 interval");
            if (q.from() == Long.MIN_VALUE || q.to() == Long.MAX_VALUE || q.to() <= q.from()) {
                throw new ZTsdbException("fill 需要有限的 [from, to) 时间范围");
            }
            long bucketCount;
            try {
                bucketCount = Math.floorDiv(Math.subtractExact(q.to() - 1, offset), interval)
                        - Math.floorDiv(Math.subtractExact(q.from(), offset), interval) + 1;
            } catch (ArithmeticException e) {
                throw new ZTsdbException("fill 时间范围过大");
            }
            if (bucketCount > 2_000_000) throw new ZTsdbException("fill 时间桶数量过大: " + bucketCount);
        }
        Collected collected = collectPoints(md, q.from(), q.to(), q.allTagMatchers(), q.fieldMatchers(), null);
        scannedOut[0] = collected.scanned();
        List<RawPoint> points = collected.points();
        Map<String, Map<String, String>> groupTags = new LinkedHashMap<>();
        Map<String, TreeMap<Long, List<Sample>>> grouped = new LinkedHashMap<>();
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
            long bucketStart = interval > 0 ? Math.floorDiv(p.timestamp() - offset, interval) * interval + offset : 0L;
            double value = type == FieldType.DOUBLE ? ((Number) raw).doubleValue()
                    : type == FieldType.LONG ? ((Number) raw).longValue() : 0.0;
            groupTags.putIfAbsent(groupKey, tagsForSeries);
            grouped.computeIfAbsent(groupKey, k -> new TreeMap<>())
                    .computeIfAbsent(bucketStart, b -> new ArrayList<>())
                    .add(new Sample(p.timestamp(), value));
        }
        List<TsResult.Series> seriesList = new ArrayList<>();
        List<String> groupKeys = new ArrayList<>(grouped.keySet());
        groupKeys.sort(String::compareTo);
        for (String gk : groupKeys) {
            TreeMap<Long, List<Sample>> buckets = grouped.get(gk);
            TreeMap<Long, TsResult.Bucket> present = new TreeMap<>();
            for (Map.Entry<Long, List<Sample>> be : buckets.entrySet()) {
                List<Sample> samples = be.getValue();
                samples.sort(Comparator.comparingLong(Sample::timestamp));
                present.put(be.getKey(), aggregate(q.agg(), q.quantile(), be.getKey(), samples));
            }
            List<TsResult.Bucket> out = new ArrayList<>();
            if (fill == Fill.NONE || interval <= 0) {
                out.addAll(present.values());
            } else {
                long b = Math.floorDiv(q.from() - offset, interval) * interval + offset;
                while (b < q.to()) {
                    TsResult.Bucket existing = present.get(b);
                    out.add(existing != null ? existing : fillBucket(fill, b, present));
                    if (b > Long.MAX_VALUE - interval) break;
                    b += interval;
                }
            }
            out = sliceBuckets(out, q.skip(), q.limit());
            bucketsOut[0] += out.size();
            seriesList.add(new TsResult.Series(groupTags.get(gk), out));
        }
        return new TsResult(seriesList);
    }

    private static List<TsResult.Bucket> sliceBuckets(List<TsResult.Bucket> in, int skip, int limit) {
        int from = Math.min(skip, in.size());
        int to = limit > 0 ? Math.min(in.size(), from + limit) : in.size();
        if (from == 0 && to == in.size()) return in;
        return new ArrayList<>(in.subList(from, to));
    }

    private static TsResult.Bucket fillBucket(Fill fill, long bucketStart, TreeMap<Long, TsResult.Bucket> present) {
        switch (fill) {
            case ZERO:
                return new TsResult.Bucket(bucketStart, 0.0, 0);
            case NULL:
                return new TsResult.Bucket(bucketStart, Double.NaN, 0, true);
            case PREVIOUS: {
                Map.Entry<Long, TsResult.Bucket> prev = present.lowerEntry(bucketStart);
                if (prev == null || prev.getValue().isNull()) {
                    return new TsResult.Bucket(bucketStart, Double.NaN, 0, true);
                }
                return new TsResult.Bucket(bucketStart, prev.getValue().value(), 0);
            }
            case LINEAR: {
                Map.Entry<Long, TsResult.Bucket> lo = present.lowerEntry(bucketStart);
                Map.Entry<Long, TsResult.Bucket> hi = present.higherEntry(bucketStart);
                if (lo == null || hi == null || lo.getValue().isNull() || hi.getValue().isNull()) {
                    return new TsResult.Bucket(bucketStart, Double.NaN, 0, true);
                }
                double v0 = lo.getValue().value();
                double v1 = hi.getValue().value();
                double ratio = (double) (bucketStart - lo.getKey()) / (double) (hi.getKey() - lo.getKey());
                return new TsResult.Bucket(bucketStart, v0 + (v1 - v0) * ratio, 0);
            }
            default:
                return new TsResult.Bucket(bucketStart, Double.NaN, 0, true);
        }
    }

    private record Sample(long timestamp, double value) {}

    private static TsResult.Bucket aggregate(TsQuery.Agg agg, double quantile, long bucketStart, List<Sample> samples) {
        int n = samples.size();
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
            case RANGE -> {
                double mn = Double.POSITIVE_INFINITY;
                double mx = Double.NEGATIVE_INFINITY;
                for (Sample x : samples) {
                    if (x.value() < mn) mn = x.value();
                    if (x.value() > mx) mx = x.value();
                }
                value = mx - mn;
            }
            case STDDEV -> {
                double s = 0;
                for (Sample x : samples) s += x.value();
                double mean = s / n;
                double sq = 0;
                for (Sample x : samples) {
                    double d = x.value() - mean;
                    sq += d * d;
                }
                value = Math.sqrt(sq / n);
            }
            case MEDIAN -> value = orderStatistic(samples, 0.5);
            case QUANTILE -> value = orderStatistic(samples, quantile);
            case INCREASE -> value = counterIncrease(samples);
            case RATE -> {
                double inc = counterIncrease(samples);
                long dt = samples.get(n - 1).timestamp() - samples.get(0).timestamp();
                value = dt > 0 ? inc * 1000.0 / dt : 0.0;
            }
            case DERIVATIVE -> {
                if (n < 2) {
                    value = 0.0;
                } else {
                    long dt = samples.get(n - 1).timestamp() - samples.get(0).timestamp();
                    value = dt > 0 ? (samples.get(n - 1).value() - samples.get(0).value()) * 1000.0 / dt : 0.0;
                }
            }
            default -> throw new ZTsdbException("未知聚合: " + agg);
        }
        return new TsResult.Bucket(bucketStart, value, n);
    }

    private static double orderStatistic(List<Sample> samples, double q) {
        int n = samples.size();
        double[] vs = new double[n];
        for (int i = 0; i < n; i++) vs[i] = samples.get(i).value();
        Arrays.sort(vs);
        double pos = q * (n - 1);
        int lo = (int) Math.floor(pos);
        int hi = (int) Math.ceil(pos);
        if (lo == hi) return vs[lo];
        return vs[lo] + (vs[hi] - vs[lo]) * (pos - lo);
    }

    private static double counterIncrease(List<Sample> samples) {
        int n = samples.size();
        if (n < 2) return 0.0;
        double inc = 0.0;
        for (int i = 1; i < n; i++) {
            double prev = samples.get(i - 1).value();
            double cur = samples.get(i).value();
            if (cur >= prev) inc += cur - prev;
            else inc += cur; // 计数器归零重置
        }
        return inc;
    }

    // ------------------------------------------------------------------ flush / compact / commit

    /**
     * 将内存中的点与旧段合并为新的列式段文件，清理旧段并截断 WAL。
     */
    public void flush() {
        long startNanos = System.nanoTime();
        Lock lock = rw.writeLock();
        lock.lock();
        try {
            flushInternal(null);
            metrics.recordFlush(System.nanoTime() - startNanos);
        } catch (RuntimeException e) {
            metrics.recordError(System.nanoTime() - startNanos, "FLUSH", e);
            throw e;
        } finally {
            lock.unlock();
        }
    }

    /** 合并重写：把每个分区内的内存点与段合并去重为一个段（与 flush 同义，语义上强调整理）。 */
    public void compact() {
        flush();
    }

    private void flushInternal(List<Path> obsoleteIn) {
        ensureOpen();
        if (storage.inMemory()) return;
        List<Path> obsolete = obsoleteIn == null ? new ArrayList<>() : obsoleteIn;
        long walSize = storage.walSize();
        boolean changed = false;
        for (MeasurementData md : measurements.values()) {
            Iterator<Map.Entry<Long, PartitionData>> it = md.partitions.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<Long, PartitionData> pe = it.next();
                long start = pe.getKey();
                PartitionData pd = pe.getValue();
                if (pd.memory.isEmpty() && !pd.dirty) continue;
                LinkedHashMap<PointKey, RawPoint> merged = new LinkedHashMap<>();
                for (SegRef s : pd.segments) {
                    for (RawPoint p : s.points) merged.put(new PointKey(p.timestamp(), p.seriesKey()), p);
                }
                for (RawPoint p : pd.memory.values()) {
                    merged.put(new PointKey(p.timestamp(), p.seriesKey()), p);
                }
                for (SegRef old : pd.segments) {
                    if (old.path != null) obsolete.add(old.path);
                }
                pd.segments.clear();
                pd.memory.clear();
                pd.dirty = false;
                changed = true;
                if (merged.isEmpty()) {
                    it.remove();
                    continue;
                }
                List<RawPoint> all = new ArrayList<>(merged.values());
                all.sort(Comparator.comparingLong(RawPoint::timestamp));
                Map<String, FieldType> schemaCopy = new LinkedHashMap<>(md.schema.fields());
                Path newPath = storage.writeSegment(md.name, start, all, schemaCopy);
                pd.segments.add(new SegRef(newPath, all));
            }
        }
        if (!changed && obsolete.isEmpty()) return;
        commit(obsolete, walSize);
    }

    private void commit(List<Path> obsolete, long walSize) {
        manifest = buildManifest(walSize);
        storage.writeManifest(manifest);
        long commits = 1;
        for (Path p : obsolete) storage.deleteSegment(p);
        if (walSize > 0) {
            storage.truncateWal();
            manifest = manifest.withWalOffset(0);
            storage.writeManifest(manifest);
            commits++;
        }
        metrics.recordManifestCommit(commits);
    }

    private TsStorage.ManifestData buildManifest(long walOffset) {
        List<TsStorage.SegmentMeta> metas = new ArrayList<>();
        for (MeasurementData md : measurements.values()) {
            for (Map.Entry<Long, PartitionData> pe : md.partitions.entrySet()) {
                long start = pe.getKey();
                PartitionData pd = pe.getValue();
                for (SegRef seg : pd.segments) {
                    if (seg.path == null) continue;
                    metas.add(new TsStorage.SegmentMeta(seg.path.getFileName().toString(), md.name, start,
                            seg.minTs, seg.maxTs, seg.points.size()));
                }
            }
        }
        return new TsStorage.ManifestData(partitionMillis, retentionMillis, storage.nextSegmentSeq(), walOffset, metas);
    }

    // ------------------------------------------------------------------ delete / retention

    public void deleteBefore(long cutoff) {
        Lock lock = rw.writeLock();
        lock.lock();
        try {
            ensureOpen();
            deleteMatching(null, p -> p.timestamp() < cutoff);
        } finally {
            lock.unlock();
        }
    }

    public void deleteRange(String measurement, long from, long to) {
        if (measurement == null || measurement.isBlank()) throw new ZTsdbException("measurement 不能为空");
        Lock lock = rw.writeLock();
        lock.lock();
        try {
            ensureOpen();
            deleteMatching(measurement, p -> p.timestamp() >= from && p.timestamp() < to);
        } finally {
            lock.unlock();
        }
    }

    /** 删除指定 measurement 下标签集合完全等于 exactTags 的整条序列。 */
    public void deleteSeries(String measurement, Map<String, String> exactTags) {
        if (measurement == null || measurement.isBlank()) throw new ZTsdbException("measurement 不能为空");
        Map<String, String> want = exactTags == null ? Map.of() : new HashMap<>(exactTags);
        for (Map.Entry<String, String> e : want.entrySet()) {
            if (e.getKey() == null || e.getValue() == null) throw new ZTsdbException("标签键值不能为 null");
        }
        Lock lock = rw.writeLock();
        lock.lock();
        try {
            ensureOpen();
            deleteMatching(measurement, p -> p.tags().equals(want));
        } finally {
            lock.unlock();
        }
    }

    private void deleteMatching(String measurement, Predicate<RawPoint> remove) {
        long removedCount = 0;
        List<Path> obsolete = new ArrayList<>();
        boolean anyChanged = false;
        for (MeasurementData md : measurements.values()) {
            if (measurement != null && !md.name.equals(measurement)) continue;
            boolean mdChanged = false;
            Iterator<Map.Entry<Long, PartitionData>> it = md.partitions.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<Long, PartitionData> pe = it.next();
                PartitionData pd = pe.getValue();
                int beforeMemory = pd.memory.size();
                if (beforeMemory > 0 && pd.memory.values().removeIf(remove)) {
                    removedCount += beforeMemory - pd.memory.size();
                    mdChanged = true;
                    pd.dirty = true;
                }
                List<SegRef> keptSegs = new ArrayList<>(pd.segments.size());
                for (SegRef seg : pd.segments) {
                    List<RawPoint> remaining = new ArrayList<>(seg.points.size());
                    for (RawPoint p : seg.points) {
                        if (!remove.test(p)) remaining.add(p);
                    }
                    if (remaining.size() == seg.points.size()) {
                        keptSegs.add(seg);
                    } else {
                        removedCount += seg.points.size() - remaining.size();
                        mdChanged = true;
                        if (remaining.isEmpty()) {
                            if (seg.path != null) obsolete.add(seg.path);
                        } else {
                            seg.points = remaining;
                            seg.updateStats();
                            keptSegs.add(seg);
                            pd.dirty = true;
                        }
                    }
                }
                pd.segments.clear();
                pd.segments.addAll(keptSegs);
                if (pd.memory.isEmpty() && pd.segments.isEmpty()) it.remove();
            }
            if (mdChanged) {
                md.rebuildTagIndex();
                anyChanged = true;
            }
        }
        if (removedCount > 0) metrics.recordDelete(removedCount);
        if (storage.inMemory() || !anyChanged) return;
        // 落盘并提交 manifest + 清空 WAL，保证已删除数据不会在重开后复活
        flushInternal(obsolete);
    }

    public void deleteMeasurement(String measurement) {
        if (measurement == null || measurement.isBlank()) throw new ZTsdbException("measurement 不能为空");
        Lock lock = rw.writeLock();
        lock.lock();
        try {
            ensureOpen();
            MeasurementData md = measurements.remove(measurement);
            if (md == null) return;
            long removed = 0;
            List<Path> obsolete = new ArrayList<>();
            for (PartitionData pd : md.partitions.values()) {
                removed += pd.memory.size();
                for (SegRef seg : pd.segments) {
                    removed += seg.points.size();
                    if (seg.path != null) obsolete.add(seg.path);
                }
            }
            metrics.recordDelete(removed);
            if (!storage.inMemory()) flushInternal(obsolete);
        } finally {
            lock.unlock();
        }
    }

    // ------------------------------------------------------------------ metadata

    public Set<String> tagKeys(String measurement) {
        Lock lock = rw.readLock();
        lock.lock();
        try {
            ensureOpen();
            MeasurementData md = measurements.get(measurement);
            if (md == null) return Set.of();
            List<String> keys = new ArrayList<>(md.tagIndex.keySet());
            Collections.sort(keys);
            return Collections.unmodifiableSet(new LinkedHashSet<>(keys));
        } finally {
            lock.unlock();
        }
    }

    public Set<String> tagValues(String measurement, String tagKey) {
        Lock lock = rw.readLock();
        lock.lock();
        try {
            ensureOpen();
            MeasurementData md = measurements.get(measurement);
            if (md == null || tagKey == null) return Set.of();
            Map<String, Set<Long>> byValue = md.tagIndex.get(tagKey);
            if (byValue == null) return Set.of();
            List<String> values = new ArrayList<>(byValue.keySet());
            Collections.sort(values);
            return Collections.unmodifiableSet(new LinkedHashSet<>(values));
        } finally {
            lock.unlock();
        }
    }

    /** 枚举某 measurement 下去重后的全部序列（标签集按 key 排序）。 */
    public Set<Map<String, String>> series(String measurement) {
        Lock lock = rw.readLock();
        lock.lock();
        try {
            ensureOpen();
            MeasurementData md = measurements.get(measurement);
            if (md == null) return Set.of();
            TreeMap<String, Map<String, String>> byKey = new TreeMap<>();
            for (PartitionData pd : md.partitions.values()) {
                for (SegRef seg : pd.segments) {
                    for (RawPoint p : seg.points) {
                        byKey.computeIfAbsent(p.seriesKey(), k -> Collections.unmodifiableMap(new TreeMap<>(p.tags())));
                    }
                }
                for (RawPoint p : pd.memory.values()) {
                    byKey.computeIfAbsent(p.seriesKey(), k -> Collections.unmodifiableMap(new TreeMap<>(p.tags())));
                }
            }
            return Collections.unmodifiableSet(new LinkedHashSet<>(byKey.values()));
        } finally {
            lock.unlock();
        }
    }

    public long seriesCount(String measurement) {
        return series(measurement).size();
    }

    /** 数据库级统计：点数、序列数、分区/段/字节、WAL 字节、时间范围。 */
    public TsdbStats stats() {
        Lock lock = rw.readLock();
        lock.lock();
        try {
            ensureOpen();
            long points = 0, memory = 0, disk = 0, partitions = 0, segments = 0, segmentBytes = 0;
            long minTs = Long.MAX_VALUE, maxTs = Long.MIN_VALUE;
            long seriesCount = 0;
            for (MeasurementData md : measurements.values()) {
                Set<String> localSeries = new HashSet<>();
                for (PartitionData pd : md.partitions.values()) {
                    partitions++;
                    for (RawPoint p : pd.memory.values()) {
                        memory++;
                        points++;
                        localSeries.add(p.seriesKey());
                        if (p.timestamp() < minTs) minTs = p.timestamp();
                        if (p.timestamp() > maxTs) maxTs = p.timestamp();
                    }
                    for (SegRef seg : pd.segments) {
                        segments++;
                        disk += seg.points.size();
                        points += seg.points.size();
                        for (RawPoint p : seg.points) {
                            localSeries.add(p.seriesKey());
                            if (p.timestamp() < minTs) minTs = p.timestamp();
                            if (p.timestamp() > maxTs) maxTs = p.timestamp();
                        }
                        if (seg.path != null) {
                            try {
                                segmentBytes += Files.size(seg.path);
                            } catch (IOException ignored) {
                            }
                        }
                    }
                }
                seriesCount += localSeries.size();
            }
            long wal = storage.walSize();
            return new TsdbStats(measurements.size(), seriesCount, points, memory, disk, partitions, segments,
                    segmentBytes, wal, points == 0 ? 0 : minTs, points == 0 ? 0 : maxTs);
        } finally {
            lock.unlock();
        }
    }

    public void setRetention(long millis) {
        if (millis < 0) throw new ZTsdbException("retention 不能为负数");
        Lock lock = rw.writeLock();
        lock.lock();
        try {
            ensureOpen();
            this.retentionMillis = millis;
            if (!storage.inMemory() && manifest != null) {
                manifest = buildManifest(manifest.walOffset());
                storage.writeManifest(manifest);
            }
        } finally {
            lock.unlock();
        }
    }

    public void applyRetention(long nowMillis) {
        Lock lock = rw.writeLock();
        lock.lock();
        try {
            ensureOpen();
            if (retentionMillis <= 0) return;
            deleteMatching(null, p -> p.timestamp() < nowMillis - retentionMillis);
        } finally {
            lock.unlock();
        }
    }

    public long retentionMillis() {
        return retentionMillis;
    }

    public Set<String> measurements() {
        Lock lock = rw.readLock();
        lock.lock();
        try {
            ensureOpen();
            return Collections.unmodifiableSet(new LinkedHashSet<>(measurements.keySet()));
        } finally {
            lock.unlock();
        }
    }

    public MeasurementSchema schema(String measurement) {
        Lock lock = rw.readLock();
        lock.lock();
        try {
            ensureOpen();
            MeasurementData md = measurements.get(measurement);
            return md == null ? null : md.schema;
        } finally {
            lock.unlock();
        }
    }

    public long partitionMillis() {
        return partitionMillis;
    }

    private void ensureOpen() {
        if (closed) throw new ZTsdbException("Tsdb 已关闭");
    }

    @Override
    public void close() {
        Lock lock = rw.writeLock();
        lock.lock();
        try {
            if (closed) return;
            try {
                flushInternal(null);
            } finally {
                closed = true;
                storage.close();
            }
        } finally {
            lock.unlock();
        }
    }
}
