package com.zifang.z.tsdb;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.HexFormat;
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
import java.util.TreeSet;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * 内嵌时序数据库入口。
 *
 * <p>结构：内存分区（按 partitionMillis 切分、每分区内按 (序列, 时间戳) 去重）+ 不可变列式段（v3 分块 + 段/块索引）；
 * 持久化由 manifest（提交点）+ WAL（预写日志）+ 段文件组成；读写通过读写锁并发，写/维护操作串行。</p>
 */
public final class Tsdb implements AutoCloseable {
    public static final long DEFAULT_PARTITION_MILLIS = 3_600_000L;

    private final TsStorage storage;
    private final Path storageDir;
    private final Map<String, RollupRule> rollups = new LinkedHashMap<>();
    private final long partitionMillis;
    private final ReentrantReadWriteLock rw = new ReentrantReadWriteLock();
    private final Map<String, MeasurementData> measurements = new LinkedHashMap<>();
    private final TsMetrics metrics = new TsMetrics();
    private final long maxMemoryPoints;
    private final long maxWalBytes;
    private final BlockCache blockCache;
    private volatile long retentionMillis = -1;
    private boolean closed;
    private TsStorage.ManifestData manifest;
    private ScheduledExecutorService maintenance;
    private boolean autoRollup;

    private record PointKey(long timestamp, String seriesKey) {}

    record Collected(List<RawPoint> points, long scanned) {}

    private record BlockKey(String path, int block) {}

    private static final class BlockCache {
        private final int capacity;
        private final LinkedHashMap<BlockKey, List<RawPoint>> map;

        BlockCache(int capacity) {
            this.capacity = capacity;
            this.map = new LinkedHashMap<>(16, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<BlockKey, List<RawPoint>> eldest) {
                    return capacity > 0 && size() > capacity;
                }
            };
        }

        synchronized List<RawPoint> get(BlockKey key) {
            return capacity <= 0 ? null : map.get(key);
        }

        synchronized void put(BlockKey key, List<RawPoint> points) {
            if (capacity > 0) map.put(key, points);
        }

        synchronized int size() {
            return map.size();
        }
    }

    private static final class SegRef {
        final Path path;
        final long seq;
        final boolean spanning;
        final long partitionStart;
        final SegmentCodec.Index index;
        final List<RawPoint> eager;
        final long minTs;
        final long maxTs;
        final int pointCount;

        SegRef(Path path, long seq, boolean spanning, SegmentCodec.Index index, List<RawPoint> eager,
               long eagerPartitionStart) {
            this.path = path;
            this.seq = seq;
            this.spanning = spanning;
            this.index = index;
            this.eager = eager;
            if (index != null) {
                this.partitionStart = index.partitionStart();
                this.minTs = index.minTs();
                this.maxTs = index.maxTs();
                this.pointCount = index.pointCount();
            } else {
                this.partitionStart = eagerPartitionStart;
                long mn = Long.MAX_VALUE, mx = Long.MIN_VALUE;
                for (RawPoint p : eager) {
                    if (p.timestamp() < mn) mn = p.timestamp();
                    if (p.timestamp() > mx) mx = p.timestamp();
                }
                this.minTs = eager.isEmpty() ? Long.MAX_VALUE : mn;
                this.maxTs = eager.isEmpty() ? Long.MIN_VALUE : mx;
                this.pointCount = eager.size();
            }
        }

        boolean overlaps(long from, long to) {
            return !(maxTs < from || minTs >= to);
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
        final List<SegRef> spanningSegments = new ArrayList<>();
        final Map<String, Map<String, Set<Long>>> tagIndex = new HashMap<>();
        final Map<String, Set<String>> spanningTagValues = new HashMap<>();

        MeasurementData(String name) {
            this.name = name;
            this.schema = new MeasurementSchema(name);
        }

        void indexTagValue(String key, String value, long partitionStart) {
            tagIndex.computeIfAbsent(key, k -> new HashMap<>())
                    .computeIfAbsent(value, v -> new HashSet<>())
                    .add(partitionStart);
        }

        void index(long partitionStart, RawPoint p) {
            for (Map.Entry<String, String> e : p.tags().entrySet()) {
                indexTagValue(e.getKey(), e.getValue(), partitionStart);
            }
        }

        void indexSegmentTags(long partitionStart, SegmentCodec.Index idx) {
            for (Map.Entry<String, List<String>> e : idx.tagDictionary().entrySet()) {
                for (String v : e.getValue()) indexTagValue(e.getKey(), v, partitionStart);
            }
        }

        void indexSpanningTags(SegRef seg) {
            if (seg.index != null) {
                for (Map.Entry<String, List<String>> e : seg.index.tagDictionary().entrySet()) {
                    Set<String> vals = spanningTagValues.computeIfAbsent(e.getKey(), k -> new TreeSet<>());
                    vals.addAll(e.getValue());
                }
            } else if (seg.eager != null) {
                for (RawPoint p : seg.eager) indexSpanningPoint(p);
            }
        }

        void indexSpanningPoint(RawPoint p) {
            for (Map.Entry<String, String> e : p.tags().entrySet()) {
                spanningTagValues.computeIfAbsent(e.getKey(), k -> new TreeSet<>()).add(e.getValue());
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
            spanningTagValues.clear();
            for (Map.Entry<Long, PartitionData> pe : partitions.entrySet()) {
                long start = pe.getKey();
                PartitionData pd = pe.getValue();
                for (RawPoint p : pd.memory.values()) index(start, p);
                for (SegRef s : pd.segments) {
                    if (s.index != null) indexSegmentTags(start, s.index);
                    else for (RawPoint p : s.eager) index(start, p);
                }
            }
            for (SegRef s : spanningSegments) indexSpanningTags(s);
        }
    }

    // ------------------------------------------------------------------ lifecycle

    private Tsdb(TsdbOptions options) {
        if (options == null) throw new ZTsdbException("options 不能为空");
        TsStorage created = new TsStorage(options.dir(), options.inMemory(), options.sync(), options.exclusiveLock());
        this.storage = created;
        this.storageDir = options.inMemory() ? null : options.dir();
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
            this.blockCache = new BlockCache(options.blockCacheBlocks());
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
            loadRollups();
            this.autoRollup = options.backgroundRollup();
            if (!storage.inMemory() && options.backgroundCompactionMillis() > 0) {
                startMaintenance(options.backgroundCompactionMillis());
            }
            ok = true;
        } finally {
            if (!ok) storage.close();
        }
    }

    private void startMaintenance(long intervalMillis) {
        maintenance = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "z-tsdb-maintenance");
            t.setDaemon(true);
            return t;
        });
        maintenance.scheduleWithFixedDelay(this::runMaintenance, intervalMillis, intervalMillis, TimeUnit.MILLISECONDS);
    }

    private void runMaintenance() {
        Lock lock = rw.writeLock();
        lock.lock();
        long t0 = System.nanoTime();
        try {
            if (closed) return;
            boolean did = false;
            if (retentionMillis > 0) {
                long cutoff = System.currentTimeMillis() - retentionMillis;
                deleteMatching(null, p -> p.timestamp() < cutoff);
                did = true;
            }
            boolean dirty = false;
            for (MeasurementData md : measurements.values()) {
                for (PartitionData pd : md.partitions.values()) {
                    if (!pd.memory.isEmpty() || pd.dirty) {
                        dirty = true;
                        break;
                    }
                }
                if (dirty) break;
            }
            if (dirty) {
                flushInternal(null);
                did = true;
            }
            if (autoRollup && !rollups.isEmpty()) {
                long upto = System.currentTimeMillis();
                boolean changed = false;
                for (RollupRule rule : List.copyOf(rollups.values())) {
                    try {
                        long before = rule.watermark();
                        runRollupInternal(rule, upto);
                        if (rule.watermark() != before) changed = true;
                    } catch (RuntimeException e) {
                        metrics.recordError(System.nanoTime() - t0, "ROLLUP", e);
                    }
                }
                if (changed) {
                    persistRollups();
                    did = true;
                }
            }
            if (did) metrics.recordBackgroundMaintenance(System.nanoTime() - t0);
        } catch (RuntimeException e) {
            metrics.recordError(System.nanoTime() - t0, "MAINTENANCE", e);
        } finally {
            lock.unlock();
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
                SegRef seg;
                try {
                    seg = openSegment(p, meta.seq(), meta.spanning(), meta.measurement(), meta.partitionStart(),
                            meta.pointCount());
                } catch (RuntimeException e) {
                    throw new ZTsdbException("加载段文件失败 " + meta.fileName() + ": " + e.getMessage(), e);
                }
                addSegment(meta.measurement(), meta.partitionStart(), seg);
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
                long seq = seqFromFileName(ls.path());
                SegRef seg = new SegRef(ls.path(), seq, false, null, new ArrayList<>(d.points()), d.partitionStart());
                addSegment(d.measurement(), d.partitionStart(), seg);
            }
            for (TsStorage.Entry e : storage.loadWalFrom(0)) addWalEntry(e);
            this.manifest = null;
        }
    }

    private SegRef openSegment(Path p, long metaSeq, boolean spanning, String measurement, long partitionStart,
                               long pointCount) {
        long seq = metaSeq > 0 ? metaSeq : seqFromFileName(p);
        SegmentCodec.Index index = SegmentCodec.tryReadIndex(p);
        if (index != null) {
            if (!index.measurement().equals(measurement) || index.partitionStart() != partitionStart
                    || index.pointCount() != pointCount) {
                throw new ZTsdbException("段文件与 manifest 不一致: " + p.getFileName());
            }
            return new SegRef(p, seq, spanning, index, null, partitionStart);
        }
        SegmentCodec.Decoded d;
        try {
            d = SegmentCodec.decode(Files.readAllBytes(p));
        } catch (IOException e) {
            throw new ZTsdbException("读取段文件失败 " + p.getFileName() + ": " + e.getMessage(), e);
        }
        if (!d.measurement().equals(measurement) || d.partitionStart() != partitionStart
                || d.points().size() != pointCount) {
            throw new ZTsdbException("段文件与 manifest 不一致: " + p.getFileName());
        }
        return new SegRef(p, seq, spanning, null, new ArrayList<>(d.points()), partitionStart);
    }

    private static long seqFromFileName(Path p) {
        if (p == null) return 0;
        String name = p.getFileName().toString();
        int dash = name.lastIndexOf('-');
        int dot = name.lastIndexOf('.');
        if (dash < 0 || dot <= dash + 1) return 0;
        try {
            return Long.parseLong(name.substring(dash + 1, dot));
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private void addSegment(String measurement, long partitionStart, SegRef seg) {
        MeasurementData md = measurements.computeIfAbsent(measurement, MeasurementData::new);
        if (seg.index != null) {
            for (Map.Entry<String, FieldType> e : seg.index.fieldTypes().entrySet()) {
                md.schema.registerField(e.getKey(), e.getValue());
            }
        } else {
            registerSchema(md, seg.eager);
        }
        if (seg.spanning) {
            md.spanningSegments.add(seg);
            md.indexSpanningTags(seg);
        } else {
            PartitionData pd = md.partitions.computeIfAbsent(partitionStart, k -> new PartitionData());
            pd.segments.add(seg);
            if (seg.index != null) {
                md.indexSegmentTags(partitionStart, seg.index);
            } else {
                for (RawPoint p : seg.eager) md.index(partitionStart, p);
            }
        }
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

    // ------------------------------------------------------------------ segment scanning (lazy blocks)

    /**
     * 扫描单个段中落在 [from, to) 的点：段级时间范围 / 标签字典 / 全文 token 裁剪，v3 段按块懒加载并做块级裁剪，
     * 块数据经 LRU 缓存。返回实际检查的点数。
     */
    private long scanSegment(SegRef seg, long from, long to, List<FullTextMatcher> textMatchers, Consumer<RawPoint> action) {
        if (!seg.overlaps(from, to)) return 0;
        if (seg.index != null && textMatchers != null) {
            for (FullTextMatcher m : textMatchers) {
                Set<String> dict = seg.index.textDictionary().get(m.field());
                if (dict == null || !dict.containsAll(m.tokens())) {
                    metrics.recordSegmentPruned();
                    return 0;
                }
            }
        }
        if (seg.eager != null) {
            long scanned = 0;
            for (RawPoint p : seg.eager) {
                long ts = p.timestamp();
                if (ts < from || ts >= to) continue;
                scanned++;
                action.accept(p);
            }
            return scanned;
        }
        long scanned = 0;
        String pathKey = seg.path.toString();
        List<SegmentCodec.BlockMeta> blocks = seg.index.blocks();
        for (int i = 0; i < blocks.size(); i++) {
            SegmentCodec.BlockMeta bm = blocks.get(i);
            if (!bm.overlaps(from, to)) {
                metrics.recordBlockSkipped();
                continue;
            }
            if (textMatchers != null && !textMatchers.isEmpty()) {
                boolean possible = true;
                for (FullTextMatcher m : textMatchers) {
                    Set<String> toks = bm.textTokens().get(m.field());
                    if (toks == null || !toks.containsAll(m.tokens())) {
                        possible = false;
                        break;
                    }
                }
                if (!possible) {
                    metrics.recordBlockSkipped();
                    continue;
                }
            }
            BlockKey key = new BlockKey(pathKey, i);
            List<RawPoint> pts = blockCache.get(key);
            if (pts == null) {
                pts = SegmentCodec.readBlock(seg.path, bm);
                blockCache.put(key, pts);
                metrics.recordBlockLoad();
            }
            for (RawPoint p : pts) {
                long ts = p.timestamp();
                if (ts < from || ts >= to) continue;
                scanned++;
                action.accept(p);
            }
        }
        return scanned;
    }

    private static boolean segmentMayMatchTags(SegRef seg, List<TagMatcher> matchers) {
        if (matchers == null || matchers.isEmpty()) return true;
        if (seg.index == null) return true; // 旧格式 eager 段没有段级标签字典
        Map<String, List<String>> dict = seg.index.tagDictionary();
        for (TagMatcher m : matchers) {
            if (m == null) continue;
            if (!m.mayMatchDictionary(dict.get(m.key()))) return false;
        }
        return true;
    }

    private List<SegRef> allSegments(MeasurementData md) {
        List<SegRef> segs = new ArrayList<>();
        for (PartitionData pd : md.partitions.values()) segs.addAll(pd.segments);
        segs.addAll(md.spanningSegments);
        segs.sort(Comparator.comparingLong(s -> s.seq));
        return segs;
    }

    private static PointKey pointKey(RawPoint p) {
        return new PointKey(p.timestamp(), p.seriesKey());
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
                }
                List<SegRef> segs = allSegments(md);
                for (SegRef seg : segs) {
                    segments++;
                    diskPoints += seg.pointCount;
                    if (!storage.inMemory() && seg.path != null) {
                        try {
                            segmentBytes += Files.size(seg.path);
                        } catch (IOException ignored) {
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
            m.put("block_cache_blocks", (long) blockCache.size());
            m.put("block_cache_capacity", (long) blockCache.capacity);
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

    /** 全文检索便捷入口：在 [from, to) 内匹配字符串字段包含查询全部词元的原始点。 */
    public List<RawPoint> search(String measurement, String field, String query, long from, long to) {
        return queryRaw(RawQuery.builder(measurement).range(from, to).match(field, query).build());
    }

    public List<RawPoint> search(String measurement, String field, String query) {
        return search(measurement, field, query, Long.MIN_VALUE, Long.MAX_VALUE);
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
        return collectPoints(md, q.from(), q.to(), q.allTagMatchers(), q.fieldMatchers(), q.textMatchers(),
                q.pointPredicate());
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
        for (SegRef seg : allSegments(md)) {
            if (!segmentMayMatchTags(seg, tagMatchers)) {
                metrics.recordSegmentPruned();
                continue;
            }
            scanSegment(seg, from, to, null, p -> {
                if (matches(p, from, to, tagMatchers, fieldMatchers, null, null)) seen.add(pointKey(p));
            });
        }
        for (Map.Entry<Long, PartitionData> pe : md.partitions.entrySet()) {
            long startTs = pe.getKey();
            if (startTs >= to) continue;
            if (from != Long.MIN_VALUE && startTs + partitionMillis <= from) continue;
            if (candidates != null && !candidates.contains(startTs)) continue;
            for (RawPoint p : pe.getValue().memory.values()) {
                if (matches(p, from, to, tagMatchers, fieldMatchers, null, null)) seen.add(pointKey(p));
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
                    for (SegRef seg : allSegments(md)) {
                        if (!segmentMayMatchTags(seg, matchers)) continue;
                        final RawPoint[] acc = {best};
                        scanned += scanSegment(seg, from, to, null, p -> {
                            if (matches(p, from, to, matchers, null, null, null)
                                    && (acc[0] == null || p.timestamp() >= acc[0].timestamp())) {
                                acc[0] = p;
                            }
                        });
                        best = acc[0];
                    }
                    for (Map.Entry<Long, PartitionData> pe : md.partitions.entrySet()) {
                        long startTs = pe.getKey();
                        if (startTs >= to) continue;
                        if (from != Long.MIN_VALUE && startTs + partitionMillis <= from) continue;
                        if (candidates != null && !candidates.contains(startTs)) continue;
                        for (RawPoint p : pe.getValue().memory.values()) {
                            scanned++;
                            if (matches(p, from, to, matchers, null, null, null)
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
                                    List<FieldMatcher> fieldMatchers, List<FullTextMatcher> textMatchers,
                                    Predicate<RawPoint> pointPredicate) {
        Set<Long> candidates = md.candidatePartitions(tagMatchers);
        if (candidates != null && candidates.isEmpty()) return new Collected(List.of(), 0);
        long scanned = 0;
        LinkedHashMap<PointKey, RawPoint> byKey = new LinkedHashMap<>();
        // 段按写入序号从旧到新扫描（跨分区段通常更旧），同 (序列, 时间戳) 后者覆盖前者
        for (SegRef seg : allSegments(md)) {
            if (!segmentMayMatchTags(seg, tagMatchers)) {
                metrics.recordSegmentPruned();
                continue;
            }
            scanned += scanSegment(seg, from, to, textMatchers, p -> {
                if (matches(p, from, to, tagMatchers, fieldMatchers, textMatchers, pointPredicate)) {
                    byKey.put(pointKey(p), p);
                }
            });
        }
        // 内存点后写入，覆盖段内同 (序列, 时间戳) 的旧值（last-write-wins）
        for (Map.Entry<Long, PartitionData> pe : md.partitions.entrySet()) {
            long startTs = pe.getKey();
            if (startTs >= to) continue;
            if (from != Long.MIN_VALUE && startTs + partitionMillis <= from) continue;
            if (candidates != null && !candidates.contains(startTs)) continue;
            for (RawPoint p : pe.getValue().memory.values()) {
                scanned++;
                if (matches(p, from, to, tagMatchers, fieldMatchers, textMatchers, pointPredicate)) {
                    byKey.put(pointKey(p), p);
                }
            }
        }
        List<RawPoint> result = new ArrayList<>(byKey.values());
        result.sort(Comparator.comparingLong(RawPoint::timestamp));
        return new Collected(result, scanned);
    }

    private static boolean matches(RawPoint p, long from, long to, List<TagMatcher> tagMatchers,
                                   List<FieldMatcher> fieldMatchers, List<FullTextMatcher> textMatchers,
                                   Predicate<RawPoint> pointPredicate) {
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
        if (textMatchers != null) {
            for (FullTextMatcher m : textMatchers) {
                if (!m.matches(p)) return false;
            }
        }
        if (pointPredicate != null && !pointPredicate.test(p)) return false;
        return true;
    }

    // ------------------------------------------------------------------ SQL & internal query hooks

    /** 执行 SQL 子集查询（详见 README「SQL 查询」）。 */
    public SqlResult querySql(String sql) {
        if (sql == null || sql.isBlank()) throw new ZTsdbException("SQL 不能为空");
        long startNanos = System.nanoTime();
        String op = "SQL";
        Lock lock = rw.readLock();
        lock.lock();
        try {
            ensureOpen();
            SqlResult result = SqlEngine.execute(this, sql);
            metrics.recordQuery(System.nanoTime() - startNanos, op, result.scannedPoints(), result.rowCount());
            return result;
        } catch (RuntimeException e) {
            metrics.recordError(System.nanoTime() - startNanos, op, e);
            throw e;
        } finally {
            lock.unlock();
        }
    }

    /** SqlEngine 专用：在已持有读锁的前提下收集原始点。 */
    Collected collectForSql(String measurement, long from, long to, List<TagMatcher> tagMatchers,
                            List<FieldMatcher> fieldMatchers, List<FullTextMatcher> textMatchers,
                            Predicate<RawPoint> pointPredicate) {
        MeasurementData md = measurements.get(measurement);
        if (md == null) return new Collected(List.of(), 0);
        return collectPoints(md, from, to, tagMatchers, fieldMatchers, textMatchers, pointPredicate);
    }

    /** SqlEngine 专用：在已持有读锁的前提下读取字段 schema。 */
    MeasurementSchema schemaForSql(String measurement) {
        MeasurementData md = measurements.get(measurement);
        return md == null ? null : md.schema;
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
        Collected collected = collectPoints(md, q.from(), q.to(), q.allTagMatchers(), q.fieldMatchers(),
                q.textMatchers(), null);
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

    record Sample(long timestamp, double value) {}

    static TsResult.Bucket aggregate(TsQuery.Agg agg, double quantile, long bucketStart, List<Sample> samples) {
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

    static double orderStatistic(List<Sample> samples, double q) {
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

    static double counterIncrease(List<Sample> samples) {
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

    /** 将内存中的点与旧段合并为新的列式段文件，清理旧段并截断 WAL。 */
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

    /**
     * 跨分区段合并：把指定 measurement 内与 [from, to) 有交集的持久化段（含跨分区段）合并为一个跨分区段，
     * 同时先把所有内存点落盘，最后一次提交。返回合并后的点数；没有可合并（候选段 &lt;= 1）时返回 0。
     */
    public int compactRange(String measurement, long from, long to) {
        if (measurement == null || measurement.isBlank()) throw new ZTsdbException("measurement 不能为空");
        if (from >= to) throw new ZTsdbException("compactRange 需要 from < to");
        Lock lock = rw.writeLock();
        lock.lock();
        try {
            ensureOpen();
            if (storage.inMemory()) return 0;
            MeasurementData md = measurements.get(measurement);
            if (md == null) return 0;
            List<Path> obsolete = new ArrayList<>();
            long[] removed = new long[1];
            boolean flushed = prepareRewrite(obsolete, null, null, removed);
            List<SegRef> candidates = new ArrayList<>();
            for (Map.Entry<Long, PartitionData> pe : md.partitions.entrySet()) {
                long start = pe.getKey();
                if (start >= to) continue;
                if (from != Long.MIN_VALUE && start + partitionMillis <= from) continue;
                for (SegRef seg : pe.getValue().segments) {
                    if (seg.overlaps(from, to)) candidates.add(seg);
                }
            }
            for (SegRef seg : md.spanningSegments) {
                if (seg.overlaps(from, to)) candidates.add(seg);
            }
            if (candidates.size() <= 1) {
                if (flushed || !obsolete.isEmpty()) commit(obsolete, storage.walSize());
                return 0;
            }
            candidates.sort(Comparator.comparingLong(s -> s.seq));
            LinkedHashMap<PointKey, RawPoint> merged = new LinkedHashMap<>();
            for (SegRef seg : candidates) {
                scanSegment(seg, Long.MIN_VALUE, Long.MAX_VALUE, null, p -> merged.put(pointKey(p), p));
            }
            // 从模型中摘除候选段
            Set<SegRef> candidateSet = Collections.newSetFromMap(new java.util.IdentityHashMap<>());
            candidateSet.addAll(candidates);
            Iterator<Map.Entry<Long, PartitionData>> pit = md.partitions.entrySet().iterator();
            while (pit.hasNext()) {
                Map.Entry<Long, PartitionData> pe = pit.next();
                PartitionData pd = pe.getValue();
                pd.segments.removeIf(candidateSet::contains);
                if (pd.segments.isEmpty() && pd.memory.isEmpty()) pit.remove();
            }
            md.spanningSegments.removeIf(candidateSet::contains);
            for (SegRef seg : candidates) if (seg.path != null) obsolete.add(seg.path);

            List<RawPoint> all = new ArrayList<>(merged.values());
            all.sort(Comparator.comparingLong(RawPoint::timestamp));
            int total = all.size();
            if (!all.isEmpty()) {
                long firstPartition = partitionStart(all.get(0).timestamp());
                Map<String, FieldType> schemaCopy = new LinkedHashMap<>(md.schema.fields());
                Path newPath = storage.writeSegment(md.name, firstPartition, all, schemaCopy);
                SegRef spanning = new SegRef(newPath, seqFromFileName(newPath), true,
                        SegmentCodec.tryReadIndex(newPath), null, firstPartition);
                md.spanningSegments.add(spanning);
            }
            md.rebuildTagIndex();
            commit(obsolete, storage.walSize());
            return total;
        } catch (RuntimeException e) {
            metrics.recordError(System.nanoTime(), "COMPACT_RANGE", e);
            throw e;
        } finally {
            lock.unlock();
        }
    }

    private void flushInternal(List<Path> obsoleteIn) {
        ensureOpen();
        if (storage.inMemory()) return;
        List<Path> obsolete = obsoleteIn == null ? new ArrayList<>() : obsoleteIn;
        long[] removed = new long[1];
        boolean changed = prepareRewrite(obsolete, null, null, removed);
        if (!changed && obsolete.isEmpty()) return;
        commit(obsolete, storage.walSize());
    }

    /**
     * 重写受影响的分区（内存点 + 旧段合并去重 → 新段；或按 remove 谓词剔除点；跨分区段在删除时同样过滤重写）。
     * 只写新段文件并更新内存模型，不写 manifest；由调用方统一 commit。
     */
    private boolean prepareRewrite(List<Path> obsolete, Predicate<RawPoint> remove, String onlyMeasurement,
                                   long[] removedOut) {
        ensureOpen();
        if (storage.inMemory()) {
            if (remove == null) return false;
            boolean any = false;
            for (MeasurementData md : measurements.values()) {
                if (onlyMeasurement != null && !md.name.equals(onlyMeasurement)) continue;
                boolean mdChanged = false;
                Iterator<Map.Entry<Long, PartitionData>> it = md.partitions.entrySet().iterator();
                while (it.hasNext()) {
                    Map.Entry<Long, PartitionData> pe = it.next();
                    PartitionData pd = pe.getValue();
                    int before = pd.memory.size();
                    if (before > 0 && pd.memory.values().removeIf(remove)) {
                        removedOut[0] += before - pd.memory.size();
                        mdChanged = true;
                    }
                    if (pd.memory.isEmpty() && pd.segments.isEmpty()) it.remove();
                }
                if (mdChanged) {
                    md.rebuildTagIndex();
                    any = true;
                }
            }
            return any;
        }
        boolean any = false;
        for (MeasurementData md : measurements.values()) {
            Predicate<RawPoint> effRemove = remove;
            if (remove != null && onlyMeasurement != null && !md.name.equals(onlyMeasurement)) {
                effRemove = null; // 其他 measurement 仅落盘内存点，保证 WAL 可截断
            }
            if (effRemove != null && !md.spanningSegments.isEmpty()) {
                // 存在跨分区段时：先把全 measurement 的点按 seq 合并去重（内存最新）再统一过滤。
                // 若确有删除，则整测量重写为一个新跨分区段，避免新段 seq 覆盖更新的普通分区段造成旧值复活。
                List<SegRef> allSegs = allSegments(md);
                LinkedHashMap<PointKey, RawPoint> mergedAll = new LinkedHashMap<>();
                for (SegRef seg : allSegs) {
                    scanSegment(seg, Long.MIN_VALUE, Long.MAX_VALUE, null, p -> mergedAll.put(pointKey(p), p));
                }
                for (PartitionData pd : md.partitions.values()) {
                    for (RawPoint p : pd.memory.values()) mergedAll.put(pointKey(p), p);
                }
                int beforeAll = mergedAll.size();
                boolean removedAny = mergedAll.values().removeIf(effRemove);
                if (removedAny) {
                    removedOut[0] += beforeAll - mergedAll.size();
                    for (SegRef seg : allSegs) if (seg.path != null) obsolete.add(seg.path);
                    md.spanningSegments.clear();
                    Iterator<Map.Entry<Long, PartitionData>> pit = md.partitions.entrySet().iterator();
                    while (pit.hasNext()) {
                        PartitionData pd = pit.next().getValue();
                        pd.segments.clear();
                        pd.memory.clear();
                        pd.dirty = false;
                        pit.remove();
                    }
                    if (!mergedAll.isEmpty()) {
                        List<RawPoint> all = new ArrayList<>(mergedAll.values());
                        all.sort(Comparator.comparingLong(RawPoint::timestamp));
                        long firstPartition = partitionStart(all.get(0).timestamp());
                        Map<String, FieldType> schemaCopy = new LinkedHashMap<>(md.schema.fields());
                        Path newPath = storage.writeSegment(md.name, firstPartition, all, schemaCopy);
                        md.spanningSegments.add(new SegRef(newPath, seqFromFileName(newPath), true,
                                SegmentCodec.tryReadIndex(newPath), null, firstPartition));
                    }
                    md.rebuildTagIndex();
                    any = true;
                    continue;
                }
            }
            boolean mdChanged = false;
            for (Map.Entry<Long, PartitionData> pe : new ArrayList<>(md.partitions.entrySet())) {
                long start = pe.getKey();
                PartitionData pd = pe.getValue();
                if (effRemove == null && pd.memory.isEmpty() && !pd.dirty) continue;
                List<SegRef> segs = new ArrayList<>(pd.segments);
                segs.sort(Comparator.comparingLong(s -> s.seq));
                LinkedHashMap<PointKey, RawPoint> merged = new LinkedHashMap<>();
                for (SegRef seg : segs) {
                    scanSegment(seg, Long.MIN_VALUE, Long.MAX_VALUE, null, p -> merged.put(pointKey(p), p));
                }
                for (RawPoint p : pd.memory.values()) merged.put(pointKey(p), p);
                if (effRemove != null) {
                    int before = merged.size();
                    boolean removedAny = merged.values().removeIf(effRemove);
                    if (removedAny) removedOut[0] += before - merged.size();
                    // 删除没有命中本分区时，若还有未落盘内存点也必须重写（后续 commit 会截断 WAL）
                    if (!removedAny && pd.memory.isEmpty() && !pd.dirty) continue;
                }
                for (SegRef old : pd.segments) if (old.path != null) obsolete.add(old.path);
                List<RawPoint> all = new ArrayList<>(merged.values());
                all.sort(Comparator.comparingLong(RawPoint::timestamp));
                pd.segments.clear();
                pd.memory.clear();
                pd.dirty = false;
                if (all.isEmpty()) {
                    md.partitions.remove(start);
                } else {
                    Map<String, FieldType> schemaCopy = new LinkedHashMap<>(md.schema.fields());
                    Path newPath = storage.writeSegment(md.name, start, all, schemaCopy);
                    pd.segments.add(new SegRef(newPath, seqFromFileName(newPath), false,
                            SegmentCodec.tryReadIndex(newPath), null, start));
                }
                mdChanged = true;
            }
            if (mdChanged) {
                md.rebuildTagIndex();
                any = true;
            }
        }
        return any;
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
                for (SegRef seg : pe.getValue().segments) {
                    if (seg.path == null) continue;
                    metas.add(new TsStorage.SegmentMeta(seg.path.getFileName().toString(), md.name,
                            seg.partitionStart, seg.minTs, seg.maxTs, seg.pointCount, seg.seq, seg.spanning));
                }
            }
            for (SegRef seg : md.spanningSegments) {
                if (seg.path == null) continue;
                metas.add(new TsStorage.SegmentMeta(seg.path.getFileName().toString(), md.name,
                        seg.partitionStart, seg.minTs, seg.maxTs, seg.pointCount, seg.seq, seg.spanning));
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
        long[] removed = new long[1];
        List<Path> obsolete = new ArrayList<>();
        boolean changed = prepareRewrite(obsolete, remove, measurement, removed);
        if (removed[0] > 0) metrics.recordDelete(removed[0]);
        if (storage.inMemory() || (!changed && obsolete.isEmpty())) return;
        commit(obsolete, storage.walSize());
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
                    removed += seg.pointCount;
                    if (seg.path != null) obsolete.add(seg.path);
                }
            }
            for (SegRef seg : md.spanningSegments) {
                removed += seg.pointCount;
                if (seg.path != null) obsolete.add(seg.path);
            }
            metrics.recordDelete(removed);
            if (!storage.inMemory()) {
                long[] removedDummy = new long[1];
                prepareRewrite(obsolete, null, null, removedDummy);
                commit(obsolete, storage.walSize());
            }
        } finally {
            lock.unlock();
        }
    }

    // ------------------------------------------------------------------ persistent rollups

    private static final String ROLLUPS_FILE = "rollups.json";

    /**
     * 新增持久化降采样规则：把 source 字段按 intervalMillis 桶用 agg 聚合后写入 target 的同标签序列。
     * 规则与 watermark 持久化到数据目录 rollups.json（内存模式仅存内存）。
     */
    public RollupRule addRollup(RollupRule rule) {
        if (rule == null) throw new ZTsdbException("rollup 规则不能为空");
        Lock lock = rw.writeLock();
        lock.lock();
        try {
            ensureOpen();
            if (rollups.containsKey(rule.id())) throw new ZTsdbException("rollup 已存在: " + rule.id());
            rollups.put(rule.id(), rule);
            persistRollups();
            return rule;
        } finally {
            lock.unlock();
        }
    }

    public RollupRule addRollup(String id, String source, String field, TsQuery.Agg agg, long intervalMillis) {
        return addRollup(new RollupRule(id, source, field, agg, intervalMillis));
    }

    public RollupRule addRollup(String id, String source, String field, TsQuery.Agg agg, long intervalMillis,
                                double quantile) {
        return addRollup(new RollupRule(id, source, RollupRule.defaultTarget(source, intervalMillis), field, agg,
                intervalMillis, quantile, 0L));
    }

    public RollupRule addRollup(String id, String source, String target, String field, TsQuery.Agg agg,
                                long intervalMillis) {
        return addRollup(new RollupRule(id, source, target, field, agg, intervalMillis, 0.5, 0L));
    }

    public boolean removeRollup(String id) {
        Lock lock = rw.writeLock();
        lock.lock();
        try {
            ensureOpen();
            RollupRule removed = rollups.remove(id);
            if (removed == null) return false;
            persistRollups();
            return true;
        } finally {
            lock.unlock();
        }
    }

    public List<RollupRule> rollupRules() {
        Lock lock = rw.readLock();
        lock.lock();
        try {
            ensureOpen();
            return List.copyOf(rollups.values());
        } finally {
            lock.unlock();
        }
    }

    public Optional<RollupRule> rollupRule(String id) {
        Lock lock = rw.readLock();
        lock.lock();
        try {
            ensureOpen();
            return Optional.ofNullable(rollups.get(id));
        } finally {
            lock.unlock();
        }
    }

    /** 运行单条 rollup，处理所有右端 &lt;= uptoMillis 且未处理过的完整时间桶；返回写入 target 的点数。 */
    public int runRollup(String id, long uptoMillis) {
        Lock lock = rw.writeLock();
        lock.lock();
        try {
            ensureOpen();
            RollupRule rule = rollups.get(id);
            if (rule == null) throw new ZTsdbException("rollup 不存在: " + id);
            int written = runRollupInternal(rule, uptoMillis);
            persistRollups();
            return written;
        } finally {
            lock.unlock();
        }
    }

    /** 运行全部 rollup，返回合计写入点数。 */
    public int runRollups(long uptoMillis) {
        Lock lock = rw.writeLock();
        lock.lock();
        try {
            ensureOpen();
            int total = 0;
            for (RollupRule rule : rollups.values()) total += runRollupInternal(rule, uptoMillis);
            persistRollups();
            return total;
        } finally {
            lock.unlock();
        }
    }

    private int runRollupInternal(RollupRule rule, long uptoMillis) {
        long interval = rule.intervalMillis();
        long watermark = rule.watermark();
        long endExclusive = Math.floorDiv(uptoMillis, interval) * interval;
        if (endExclusive <= watermark) return 0;
        MeasurementData md = measurements.get(rule.source());
        if (md == null) {
            rule.setWatermark(endExclusive);
            return 0;
        }
        FieldType ft = md.schema.fieldType(rule.field());
        if (ft == null) {
            rule.setWatermark(endExclusive);
            return 0;
        }
        if (rule.agg() != TsQuery.Agg.COUNT && ft != FieldType.DOUBLE && ft != FieldType.LONG) {
            throw new ZTsdbException("rollup " + rule.id() + " 聚合需要数值字段: " + rule.field());
        }
        Collected collected = collectPoints(md, watermark, endExclusive, null, null, null, null);
        // bucket -> seriesKey -> (tags, samples 或 count)
        TreeMap<Long, LinkedHashMap<String, RollupSeries>> buckets = new TreeMap<>();
        for (RawPoint p : collected.points()) {
            Object raw = p.field(rule.field());
            if (raw == null) continue;
            long bucket = Math.floorDiv(p.timestamp(), interval) * interval;
            RollupSeries rs = buckets.computeIfAbsent(bucket, b -> new LinkedHashMap<>())
                    .computeIfAbsent(p.seriesKey(), k -> new RollupSeries(p.tags()));
            if (rule.agg() == TsQuery.Agg.COUNT) {
                rs.count++;
            } else if (raw instanceof Number n) {
                rs.samples.add(new Sample(p.timestamp(), n.doubleValue()));
            }
        }
        List<WritePoint> writes = new ArrayList<>();
        for (Map.Entry<Long, LinkedHashMap<String, RollupSeries>> be : buckets.entrySet()) {
            long bucket = be.getKey();
            for (Map.Entry<String, RollupSeries> se : be.getValue().entrySet()) {
                RollupSeries rs = se.getValue();
                if (rule.agg() == TsQuery.Agg.COUNT) {
                    writes.add(new WritePoint(rule.target(), bucket, rs.tags, Map.of(rule.field(), rs.count)));
                } else if (!rs.samples.isEmpty()) {
                    double value = aggregate(rule.agg(), rule.quantile(), bucket, rs.samples).value();
                    writes.add(new WritePoint(rule.target(), bucket, rs.tags, Map.of(rule.field(), value)));
                }
            }
        }
        int written = 0;
        if (!writes.isEmpty()) {
            // 先做类型校验与归一化，再先写 WAL 后更新内存（与普通写入顺序一致，保证可恢复）
            List<TsStorage.Entry> entries = new ArrayList<>(writes.size());
            List<RawPoint> pointsToApply = new ArrayList<>(writes.size());
            List<String> targetNames = new ArrayList<>(writes.size());
            for (WritePoint wp : writes) {
                String m = wp.measurement();
                MeasurementData targetMd = measurements.computeIfAbsent(m, MeasurementData::new);
                Map<String, Object> normalizedFields = new LinkedHashMap<>();
                for (Map.Entry<String, Object> fe : wp.fields().entrySet()) {
                    FieldType type = FieldType.infer(fe.getValue());
                    FieldType known = targetMd.schema.fieldType(fe.getKey());
                    if (known == null) {
                        targetMd.schema.registerField(fe.getKey(), type);
                    } else if (known != type) {
                        throw new ZTsdbException("rollup 目标字段类型冲突: " + m + "." + fe.getKey());
                    }
                    normalizedFields.put(fe.getKey(), type.normalize(fe.getValue()));
                }
                RawPoint point = new RawPoint(wp.timestamp(), wp.tags(), normalizedFields);
                pointsToApply.add(point);
                targetNames.add(m);
                entries.add(new TsStorage.Entry(m, point));
                written++;
            }
            if (!storage.inMemory()) {
                metrics.addWalBytes(storage.appendWal(entries));
            }
            for (int i = 0; i < pointsToApply.size(); i++) {
                applyToMemory(targetNames.get(i), pointsToApply.get(i));
            }
            if (!storage.inMemory()) maybeAutoFlush();
        }
        rule.setWatermark(endExclusive);
        return written;
    }

    private static final class RollupSeries {
        final Map<String, String> tags;
        long count;
        final List<Sample> samples = new ArrayList<>();

        RollupSeries(Map<String, String> tags) {
            this.tags = tags;
        }
    }

    private void loadRollups() {
        if (storage.inMemory()) return;
        Path f = storageDir.resolve(ROLLUPS_FILE);
        if (!Files.exists(f)) return;
        try {
            String text = Files.readString(f, StandardCharsets.UTF_8);
            if (text.isBlank()) return;
            Map<String, Object> root = Json.parseObject(text);
            if (root.get("rules") instanceof List<?> list) {
                for (Object o : list) {
                    if (!(o instanceof Map<?, ?> rm)) continue;
                    Map<String, Object> m = castStringMap(rm);
                    String id = String.valueOf(m.get("id"));
                    String source = String.valueOf(m.get("source"));
                    String target = String.valueOf(m.get("target"));
                    String field = String.valueOf(m.get("field"));
                    TsQuery.Agg agg = TsQuery.Agg.valueOf(String.valueOf(m.get("agg")));
                    long interval = ((Number) m.get("interval")).longValue();
                    double quantile = m.get("quantile") == null ? 0.5 : ((Number) m.get("quantile")).doubleValue();
                    long watermark = m.get("watermark") == null ? 0L : ((Number) m.get("watermark")).longValue();
                    RollupRule rule = new RollupRule(id, source, target, field, agg, interval, quantile, watermark);
                    rollups.put(id, rule);
                }
            }
        } catch (IOException | RuntimeException e) {
            throw new ZTsdbException("读取 rollups.json 失败: " + e.getMessage(), e);
        }
    }

    private void persistRollups() {
        if (storage.inMemory()) return;
        if (rollups.isEmpty() && !Files.exists(storageDir.resolve(ROLLUPS_FILE))) return;
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("version", 1);
        List<Map<String, Object>> rules = new ArrayList<>();
        for (RollupRule r : rollups.values()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", r.id());
            m.put("source", r.source());
            m.put("target", r.target());
            m.put("field", r.field());
            m.put("agg", r.agg().name());
            m.put("interval", r.intervalMillis());
            m.put("quantile", r.quantile());
            m.put("watermark", r.watermark());
            rules.add(m);
        }
        root.put("rules", rules);
        byte[] bytes = Json.stringify(root).getBytes(StandardCharsets.UTF_8);
        Path tmp = storageDir.resolve(ROLLUPS_FILE + ".tmp");
        Path target = storageDir.resolve(ROLLUPS_FILE);
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buf = ByteBuffer.wrap(bytes);
            while (buf.hasRemaining()) ch.write(buf);
            ch.force(true);
        } catch (IOException e) {
            throw new ZTsdbException("写入 rollups.json.tmp 失败: " + e.getMessage(), e);
        }
        try {
            try {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException atomicUnsupported) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new ZTsdbException("提交 rollups.json 失败: " + e.getMessage(), e);
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> castStringMap(Map<?, ?> m) {
        return (Map<String, Object>) m;
    }

    // ------------------------------------------------------------------ metadata

    public Set<String> tagKeys(String measurement) {
        Lock lock = rw.readLock();
        lock.lock();
        try {
            ensureOpen();
            MeasurementData md = measurements.get(measurement);
            if (md == null) return Set.of();
            Set<String> keys = new TreeSet<>();
            keys.addAll(md.tagIndex.keySet());
            keys.addAll(md.spanningTagValues.keySet());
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
            Set<String> values = new TreeSet<>();
            Map<String, Set<Long>> byValue = md.tagIndex.get(tagKey);
            if (byValue != null) values.addAll(byValue.keySet());
            Set<String> span = md.spanningTagValues.get(tagKey);
            if (span != null) values.addAll(span);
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
            for (SegRef seg : allSegments(md)) {
                scanSegment(seg, Long.MIN_VALUE, Long.MAX_VALUE, null, p ->
                        byKey.computeIfAbsent(p.seriesKey(),
                                k -> Collections.unmodifiableMap(new TreeMap<>(p.tags()))));
            }
            for (PartitionData pd : md.partitions.values()) {
                for (RawPoint p : pd.memory.values()) {
                    byKey.computeIfAbsent(p.seriesKey(),
                            k -> Collections.unmodifiableMap(new TreeMap<>(p.tags())));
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
            return computeStats(null);
        } finally {
            lock.unlock();
        }
    }

    /**
     * 按 measurement 分组的统计快照（顺序与 measurements() 一致）；只读段索引，不加载数据块。
     */
    public Map<String, TsdbStats> statsByMeasurement() {
        Lock lock = rw.readLock();
        lock.lock();
        try {
            ensureOpen();
            Map<String, TsdbStats> out = new LinkedHashMap<>();
            for (String name : measurements.keySet()) out.put(name, computeStats(name));
            return out;
        } finally {
            lock.unlock();
        }
    }

    private TsdbStats computeStats(String onlyMeasurement) {
        long points = 0, memory = 0, disk = 0, partitions = 0, segments = 0, segmentBytes = 0;
        long minTs = Long.MAX_VALUE, maxTs = Long.MIN_VALUE;
        long seriesCount = 0;
        long measCount = 0;
        for (MeasurementData md : measurements.values()) {
            if (onlyMeasurement != null && !md.name.equals(onlyMeasurement)) continue;
            measCount++;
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
            }
            List<SegRef> segs = allSegments(md);
            for (SegRef seg : segs) {
                segments++;
                disk += seg.pointCount;
                points += seg.pointCount;
                if (seg.pointCount > 0) {
                    if (seg.minTs < minTs) minTs = seg.minTs;
                    if (seg.maxTs > maxTs) maxTs = seg.maxTs;
                }
                if (seg.index != null) {
                    localSeries.addAll(seg.index.seriesKeys());
                } else if (seg.eager != null) {
                    for (RawPoint p : seg.eager) localSeries.add(p.seriesKey());
                }
                if (!storage.inMemory() && seg.path != null) {
                    try {
                        segmentBytes += Files.size(seg.path);
                    } catch (IOException ignored) {
                    }
                }
            }
            seriesCount += localSeries.size();
        }
        long wal = onlyMeasurement == null ? storage.walSize() : 0;
        return new TsdbStats(measCount, seriesCount, points, memory, disk, partitions, segments,
                segmentBytes, wal, points == 0 ? 0 : minTs, points == 0 ? 0 : maxTs);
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

    // ------------------------------------------------------------------ snapshot / verify

    /**
     * 生成数据目录的一致性快照：写锁内先 flush 全部内存点，再把 manifest、生效段文件与 rollups.json
     * 复制到 targetDir，并写出带 SHA-256 校验清单的 snapshot.json。targetDir 必须不存在或为空目录。
     * 快照目录可直接用 {@link #open(Path)} 打开，也可先 {@link #verifySnapshot(Path)} 校验完整性。
     */
    public SnapshotInfo snapshot(Path targetDir) {
        if (targetDir == null) throw new ZTsdbException("快照目录不能为空");
        Lock lock = rw.writeLock();
        lock.lock();
        try {
            ensureOpen();
            if (storage.inMemory()) throw new ZTsdbException("内存库不支持快照");
            flushInternal(null);
            if (Files.exists(targetDir)) {
                if (!Files.isDirectory(targetDir)) throw new ZTsdbException("快照目标不是目录: " + targetDir);
                try (var s = Files.list(targetDir)) {
                    if (s.findAny().isPresent()) throw new ZTsdbException("快照目标目录必须为空: " + targetDir);
                }
            } else {
                Files.createDirectories(targetDir);
            }
            Path segOut = Files.createDirectories(targetDir.resolve("segments"));
            List<SnapshotInfo.FileEntry> entries = new ArrayList<>();
            copyForSnapshot(storageDir.resolve("manifest.zts"), targetDir.resolve("manifest.zts"),
                    "manifest.zts", entries);
            int segCount = 0;
            if (manifest != null) {
                for (TsStorage.SegmentMeta meta : manifest.segments()) {
                    String name = meta.fileName();
                    copyForSnapshot(storageDir.resolve("segments").resolve(name), segOut.resolve(name),
                            "segments/" + name, entries);
                    segCount++;
                }
            }
            Path rollupFile = storageDir.resolve(ROLLUPS_FILE);
            if (Files.exists(rollupFile)) {
                copyForSnapshot(rollupFile, targetDir.resolve(ROLLUPS_FILE), ROLLUPS_FILE, entries);
            }
            long total = 0;
            for (SnapshotInfo.FileEntry e : entries) total += e.size();
            String manifestSha = entries.get(0).sha256();
            long createdAt = System.currentTimeMillis();
            Map<String, Object> meta = new LinkedHashMap<>();
            meta.put("version", SnapshotInfo.FORMAT_VERSION);
            meta.put("created_at", createdAt);
            meta.put("segment_count", segCount);
            meta.put("total_bytes", total);
            meta.put("manifest_sha256", manifestSha);
            List<Map<String, Object>> fileList = new ArrayList<>(entries.size());
            for (SnapshotInfo.FileEntry e : entries) fileList.add(e.toMap());
            meta.put("files", fileList);
            Path tmp = targetDir.resolve(SnapshotInfo.INFO_FILE + ".tmp");
            Files.writeString(tmp, Json.stringify(meta), StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
            Files.move(tmp, targetDir.resolve(SnapshotInfo.INFO_FILE),
                    StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            return new SnapshotInfo(targetDir, createdAt, segCount, total, manifestSha, entries);
        } catch (IOException e) {
            throw new ZTsdbException("生成快照失败: " + e.getMessage(), e);
        } finally {
            lock.unlock();
        }
    }

    private static void copyForSnapshot(Path src, Path dst, String relName, List<SnapshotInfo.FileEntry> out)
            throws IOException {
        if (!Files.isRegularFile(src)) throw new ZTsdbException("快照源文件缺失: " + src);
        Files.copy(src, dst, StandardCopyOption.REPLACE_EXISTING);
        out.add(new SnapshotInfo.FileEntry(relName, Files.size(dst), sha256Hex(dst)));
    }

    /**
     * 校验快照目录：读取 snapshot.json，逐文件核对大小与 SHA-256，并确认 manifest 哈希与记录一致。
     * 校验失败抛 {@link ZTsdbException}，成功返回快照元数据。
     */
    public static SnapshotInfo verifySnapshot(Path snapshotDir) {
        if (snapshotDir == null) throw new ZTsdbException("快照目录不能为空");
        Path infoPath = snapshotDir.resolve(SnapshotInfo.INFO_FILE);
        if (!Files.isRegularFile(infoPath)) throw new ZTsdbException("快照缺少 " + SnapshotInfo.INFO_FILE);
        try {
            Map<String, Object> meta = Json.parseObject(Files.readString(infoPath, StandardCharsets.UTF_8));
            Object ver = meta.get("version");
            if (!(ver instanceof Number n) || n.intValue() != SnapshotInfo.FORMAT_VERSION) {
                throw new ZTsdbException("不支持快照元数据版本: " + ver);
            }
            if (!(meta.get("files") instanceof List<?> rawFiles) || rawFiles.isEmpty()) {
                throw new ZTsdbException("快照元数据缺少文件清单");
            }
            Path root = snapshotDir.toAbsolutePath().normalize();
            List<SnapshotInfo.FileEntry> entries = new ArrayList<>();
            long total = 0;
            for (Object o : rawFiles) {
                if (!(o instanceof Map<?, ?> fm)) throw new ZTsdbException("快照文件清单项非法");
                String rel = fm.get("path") == null ? null : String.valueOf(fm.get("path"));
                if (rel == null || rel.isBlank() || rel.startsWith("/") || rel.contains("\\")) {
                    throw new ZTsdbException("快照文件路径非法: " + rel);
                }
                Path file = root.resolve(rel).normalize();
                if (!file.startsWith(root) || !Files.isRegularFile(file)) {
                    throw new ZTsdbException("快照文件缺失或越界: " + rel);
                }
                long size = ((Number) fm.get("size")).longValue();
                long actualSize = Files.size(file);
                if (actualSize != size) {
                    throw new ZTsdbException("快照文件大小不匹配: " + rel + " 期望 " + size + " 实际 " + actualSize);
                }
                String sha = String.valueOf(fm.get("sha256"));
                String actualSha = sha256Hex(file);
                if (!actualSha.equalsIgnoreCase(sha)) {
                    throw new ZTsdbException("快照文件校验和不匹配: " + rel);
                }
                entries.add(new SnapshotInfo.FileEntry(rel, size, actualSha));
                total += size;
            }
            String manifestSha = entries.stream().filter(e -> e.path().equals("manifest.zts"))
                    .map(SnapshotInfo.FileEntry::sha256).findFirst()
                    .orElseThrow(() -> new ZTsdbException("快照缺少 manifest.zts"));
            if (!manifestSha.equalsIgnoreCase(String.valueOf(meta.get("manifest_sha256")))) {
                throw new ZTsdbException("快照 manifest 哈希与元数据不一致");
            }
            long createdAt = meta.get("created_at") instanceof Number createdNum ? createdNum.longValue() : 0L;
            int segCount = meta.get("segment_count") instanceof Number segNum ? segNum.intValue() : 0;
            return new SnapshotInfo(snapshotDir, createdAt, segCount, total, manifestSha, entries);
        } catch (IOException | NumberFormatException e) {
            throw new ZTsdbException("校验快照失败: " + e.getMessage(), e);
        }
    }

    private static String sha256Hex(Path file) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            try (var in = Files.newInputStream(file)) {
                byte[] buf = new byte[8192];
                int n;
                while ((n = in.read(buf)) > 0) md.update(buf, 0, n);
            }
            return HexFormat.of().formatHex(md.digest());
        } catch (Exception e) {
            throw new ZTsdbException("计算 SHA-256 失败: " + file, e);
        }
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
            ScheduledExecutorService m = maintenance;
            if (m != null) m.shutdownNow();
        }
    }
}
