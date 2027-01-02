package com.zifang.z.tsdb;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import java.util.zip.CRC32;

/**
 * 时序持久化：manifest（段清单 + WAL 偏移 + 配置）、WAL 帧（CRC32）、列式段文件（临时文件 + 原子改名）。
 *
 * <p>目录布局：</p>
 * <pre>
 * &lt;dir&gt;/
 *   LOCK             独占文件锁
 *   manifest.zts     提交点：生效段清单、WAL 已覆盖偏移、partitionMillis、retention、下一段序号
 *   wal.log          WAL 帧 [magic][len][crc32][payload]
 *   segments/
 *     seg-*.zts      列式压缩段
 * </pre>
 */
final class TsStorage implements AutoCloseable {
    private static final int WAL_MAGIC = 0x5A545357; // ZTSW
    private static final int MANIFEST_MAGIC = 0x5A54534D; // ZTSM
    private static final int MANIFEST_VERSION = 2;
    private static final String MANIFEST_FILE = "manifest.zts";
    private static final String WAL_FILE = "wal.log";
    private static final String LOCK_FILE = "LOCK";
    private static final Pattern SEG_NAME = Pattern.compile("seg-[0-9a-z]+-\\d+\\.zts");

    record Entry(String measurement, RawPoint point) {}

    record SegmentMeta(String fileName, String measurement, long partitionStart, long minTs, long maxTs,
                       long pointCount, long seq, boolean spanning) {}

    record ManifestData(long partitionMillis, long retentionMillis, long nextSegmentSeq, long walOffset,
                        List<SegmentMeta> segments) {
        ManifestData withWalOffset(long offset) {
            return new ManifestData(partitionMillis, retentionMillis, nextSegmentSeq, offset, segments);
        }

        ManifestData withRetention(long retention) {
            return new ManifestData(partitionMillis, retention, nextSegmentSeq, walOffset, segments);
        }
    }

    record LegacySegment(Path path, SegmentCodec.Decoded decoded) {}

    private final Path dir;
    private final Path walPath;
    private final Path segmentsDir;
    private final Path manifestPath;
    private final Path lockPath;
    private final boolean inMemory;
    private final boolean sync;
    private final boolean exclusiveLock;
    private FileChannel lockChannel;
    private FileLock fileLock;
    private long nextSegmentSeq = 1;

    TsStorage(Path dir, boolean inMemory, boolean sync, boolean exclusiveLock) {
        this.dir = dir;
        this.inMemory = inMemory;
        this.sync = sync;
        this.exclusiveLock = exclusiveLock;
        this.walPath = dir == null ? null : dir.resolve(WAL_FILE);
        this.segmentsDir = dir == null ? null : dir.resolve("segments");
        this.manifestPath = dir == null ? null : dir.resolve(MANIFEST_FILE);
        this.lockPath = dir == null ? null : dir.resolve(LOCK_FILE);
        if (!inMemory) {
            try {
                Files.createDirectories(segmentsDir);
                if (!Files.exists(walPath)) Files.createFile(walPath);
            } catch (IOException e) {
                throw new ZTsdbException("初始化时序存储失败: " + dir, e);
            }
            if (exclusiveLock) acquireLock();
        }
    }

    private void acquireLock() {
        try {
            lockChannel = FileChannel.open(lockPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            try {
                fileLock = lockChannel.tryLock();
            } catch (OverlappingFileLockException e) {
                fileLock = null;
            }
            if (fileLock == null) {
                closeQuietly();
                throw new ZTsdbException("数据目录已被另一个 Tsdb 实例占用: " + dir);
            }
        } catch (IOException e) {
            closeQuietly();
            throw new ZTsdbException("获取数据目录锁失败: " + dir, e);
        }
    }

    private void closeQuietly() {
        if (fileLock != null) {
            try {
                fileLock.release();
            } catch (IOException ignored) {
            }
            fileLock = null;
        }
        if (lockChannel != null) {
            try {
                lockChannel.close();
            } catch (IOException ignored) {
            }
            lockChannel = null;
        }
    }

    @Override
    public void close() {
        closeQuietly();
    }

    boolean inMemory() {
        return inMemory;
    }

    // ------------------------------------------------------------------ manifest

    ManifestData readManifest() {
        if (inMemory || !Files.exists(manifestPath)) return null;
        try {
            byte[] all = Files.readAllBytes(manifestPath);
            if (all.length < 8) throw new ZTsdbException("manifest 损坏：长度不足");
            byte[] body = new byte[all.length - 4];
            System.arraycopy(all, 0, body, 0, body.length);
            int expected = ((all[all.length - 4] & 0xFF) << 24) | ((all[all.length - 3] & 0xFF) << 16)
                    | ((all[all.length - 2] & 0xFF) << 8) | (all[all.length - 1] & 0xFF);
            CRC32 crc = new CRC32();
            crc.update(body);
            if ((int) crc.getValue() != expected) throw new ZTsdbException("manifest CRC 校验失败");
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(body));
            if (in.readInt() != MANIFEST_MAGIC) throw new ZTsdbException("manifest 魔数错误");
            int version = in.readInt();
            if (version < 1 || version > MANIFEST_VERSION) throw new ZTsdbException("不支持的 manifest 版本: " + version);
            long partitionMillis = in.readLong();
            long retentionMillis = in.readLong();
            long nextSeq = in.readLong();
            long walOffset = in.readLong();
            int segCount = in.readInt();
            if (segCount < 0 || segCount > 1_000_000) throw new ZTsdbException("manifest 段数量非法: " + segCount);
            List<SegmentMeta> segs = new ArrayList<>(segCount);
            for (int i = 0; i < segCount; i++) {
                String fileName = readString(in);
                String measurement = readString(in);
                long partitionStart = in.readLong();
                long minTs = in.readLong();
                long maxTs = in.readLong();
                long pointCount = in.readLong();
                long seq = 0;
                boolean spanning = false;
                if (version >= 2) {
                    seq = in.readLong();
                    spanning = in.readBoolean();
                }
                segs.add(new SegmentMeta(fileName, measurement, partitionStart, minTs, maxTs, pointCount, seq, spanning));
            }
            return new ManifestData(partitionMillis, retentionMillis, nextSeq, walOffset, List.copyOf(segs));
        } catch (IOException e) {
            throw new ZTsdbException("读取 manifest 失败: " + e.getMessage(), e);
        }
    }

    void writeManifest(ManifestData m) {
        if (inMemory) return;
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bos);
            out.writeInt(MANIFEST_MAGIC);
            out.writeInt(MANIFEST_VERSION);
            out.writeLong(m.partitionMillis());
            out.writeLong(m.retentionMillis());
            out.writeLong(m.nextSegmentSeq());
            out.writeLong(m.walOffset());
            out.writeInt(m.segments().size());
            for (SegmentMeta meta : m.segments()) {
                writeString(out, meta.fileName());
                writeString(out, meta.measurement());
                out.writeLong(meta.partitionStart());
                out.writeLong(meta.minTs());
                out.writeLong(meta.maxTs());
                out.writeLong(meta.pointCount());
                out.writeLong(meta.seq());
                out.writeBoolean(meta.spanning());
            }
            out.flush();
            byte[] body = bos.toByteArray();
            CRC32 crc = new CRC32();
            crc.update(body);
            byte[] all = new byte[body.length + 4];
            System.arraycopy(body, 0, all, 0, body.length);
            int crcVal = (int) crc.getValue();
            all[body.length] = (byte) (crcVal >>> 24);
            all[body.length + 1] = (byte) (crcVal >>> 16);
            all[body.length + 2] = (byte) (crcVal >>> 8);
            all[body.length + 3] = (byte) crcVal;
            Path tmp = dir.resolve(MANIFEST_FILE + ".tmp");
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING)) {
                ByteBuffer buf = ByteBuffer.wrap(all);
                while (buf.hasRemaining()) ch.write(buf);
                if (sync) ch.force(true);
            }
            try {
                Files.move(tmp, manifestPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, manifestPath, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new ZTsdbException("写 manifest 失败: " + e.getMessage(), e);
        }
    }

    long nextSegmentSeq() {
        return nextSegmentSeq;
    }

    void setNextSegmentSeq(long seq) {
        if (seq > 0) this.nextSegmentSeq = seq;
    }

    // ------------------------------------------------------------------ WAL

    long walSize() {
        if (inMemory) return 0L;
        try {
            return Files.size(walPath);
        } catch (IOException e) {
            throw new ZTsdbException("读取 WAL 大小失败: " + e.getMessage(), e);
        }
    }

    List<Entry> loadWalFrom(long offset) {
        if (inMemory || !Files.exists(walPath)) return List.of();
        try {
            byte[] all = Files.readAllBytes(walPath);
            int start = offset <= 0 ? 0 : (int) Math.min(offset, all.length);
            int pos = start;
            int lastGood = start;
            List<Entry> entries = new ArrayList<>();
            while (pos + 12 <= all.length) {
                ByteBuffer buf = ByteBuffer.wrap(all, pos, all.length - pos);
                int magic = buf.getInt();
                int len = buf.getInt();
                int crc = buf.getInt();
                if (magic != WAL_MAGIC || len < 0 || len > all.length - pos - 12) break;
                byte[] payload = new byte[len];
                buf.get(payload);
                CRC32 c = new CRC32();
                c.update(payload);
                if ((int) c.getValue() != crc) break;
                try {
                    DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
                    int count = in.readInt();
                    if (count < 0) break;
                    List<Entry> frameEntries = new ArrayList<>(count);
                    for (int i = 0; i < count; i++) frameEntries.add(readEntry(in));
                    entries.addAll(frameEntries);
                } catch (IOException | RuntimeException e) {
                    break;
                }
                pos += 12 + len;
                lastGood = pos;
            }
            if (lastGood < all.length) {
                try (FileChannel ch = FileChannel.open(walPath, StandardOpenOption.WRITE)) {
                    ch.truncate(lastGood);
                    if (sync) ch.force(true);
                }
            }
            return entries;
        } catch (IOException e) {
            throw new ZTsdbException("读取时序 WAL 失败: " + e.getMessage(), e);
        }
    }

    long appendWal(List<Entry> entries) {
        if (inMemory || entries == null || entries.isEmpty()) return 0L;
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bos);
            out.writeInt(entries.size());
            for (Entry e : entries) writeEntry(out, e);
            out.flush();
            byte[] payload = bos.toByteArray();
            CRC32 crc = new CRC32();
            crc.update(payload);
            ByteBuffer frame = ByteBuffer.allocate(12 + payload.length);
            frame.putInt(WAL_MAGIC).putInt(payload.length).putInt((int) crc.getValue()).put(payload);
            frame.flip();
            int written = frame.limit();
            try (FileChannel ch = FileChannel.open(walPath, StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
                while (frame.hasRemaining()) ch.write(frame);
                if (sync) ch.force(true);
            }
            return written;
        } catch (IOException e) {
            throw new ZTsdbException("写时序 WAL 失败: " + e.getMessage(), e);
        }
    }

    void truncateWal() {
        if (inMemory || walPath == null) return;
        try (FileChannel ch = FileChannel.open(walPath, StandardOpenOption.WRITE)) {
            ch.truncate(0);
            if (sync) ch.force(true);
        } catch (IOException e) {
            throw new ZTsdbException("清空时序 WAL 失败: " + e.getMessage(), e);
        }
    }

    // ------------------------------------------------------------------ segments

    Path segmentPath(String fileName) {
        return segmentsDir.resolve(fileName);
    }

    SegmentCodec.Decoded readSegment(Path p) {
        try {
            return SegmentCodec.decode(Files.readAllBytes(p));
        } catch (IOException e) {
            throw new ZTsdbException("读取段文件失败 " + p.getFileName() + ": " + e.getMessage(), e);
        }
    }

    Path writeSegment(String measurement, long partitionStart, List<RawPoint> points, Map<String, FieldType> schemaFields) {
        if (inMemory) return null;
        byte[] bytes = SegmentCodec.encode(measurement, partitionStart, points, schemaFields);
        long seq = nextSegmentSeq++;
        String name = "seg-" + Long.toUnsignedString(System.currentTimeMillis(), 36) + "-" + seq + ".zts";
        Path target = segmentsDir.resolve(name);
        Path tmp = segmentsDir.resolve(name + ".tmp");
        try {
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING)) {
                ByteBuffer buf = ByteBuffer.wrap(bytes);
                while (buf.hasRemaining()) ch.write(buf);
                if (sync) ch.force(true);
            }
            try {
                Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }
            return target;
        } catch (IOException e) {
            try {
                Files.deleteIfExists(tmp);
            } catch (IOException ignored) {
            }
            throw new ZTsdbException("写段文件失败: " + e.getMessage(), e);
        }
    }

    void deleteSegment(Path path) {
        if (path == null || inMemory) return;
        try {
            Files.deleteIfExists(path);
        } catch (IOException e) {
            throw new ZTsdbException("删除段文件失败: " + path + ": " + e.getMessage(), e);
        }
    }

    /**
     * 清理不在 manifest 清单里的残留文件：
     * 命名符合 seg-*.zts 的视为崩溃残留的孤儿段并删除；*.tmp 直接删除；
     * 其余无法识别的 .zts 文件视为损坏/污染，直接报错。
     */
    void cleanupSegments(Set<String> liveNames) {
        if (inMemory) return;
        try (Stream<Path> stream = Files.list(segmentsDir)) {
            List<Path> files = stream.sorted(Comparator.comparing(Path::toString)).toList();
            for (Path p : files) {
                String name = p.getFileName().toString();
                if (liveNames.contains(name)) continue;
                if (name.endsWith(".tmp")) {
                    Files.deleteIfExists(p);
                } else if (name.endsWith(".zts")) {
                    if (SEG_NAME.matcher(name).matches()) {
                        Files.deleteIfExists(p);
                    } else {
                        throw new ZTsdbException("发现无法识别的段文件: " + name);
                    }
                }
            }
        } catch (IOException e) {
            throw new ZTsdbException("清理段目录失败: " + e.getMessage(), e);
        }
    }

    /** 旧版（无 manifest）目录迁移：读取 segments 目录下全部 .zts 段（v1/v2 均可）。 */
    List<LegacySegment> loadLegacySegments() {
        if (inMemory || !Files.isDirectory(segmentsDir)) return List.of();
        List<LegacySegment> result = new ArrayList<>();
        try (Stream<Path> files = Files.list(segmentsDir)) {
            List<Path> segFiles = files.filter(p -> p.getFileName().toString().endsWith(".zts"))
                    .sorted(Comparator.comparing(Path::toString)).toList();
            for (Path p : segFiles) {
                SegmentCodec.Decoded decoded;
                try {
                    decoded = SegmentCodec.decode(Files.readAllBytes(p));
                } catch (ZTsdbException e) {
                    throw new ZTsdbException("加载段文件失败 " + p.getFileName() + ": " + e.getMessage(), e);
                } catch (IOException e) {
                    throw new ZTsdbException("读取段文件失败 " + p.getFileName() + ": " + e.getMessage(), e);
                }
                bumpSeqFromName(p.getFileName().toString());
                result.add(new LegacySegment(p, decoded));
            }
        } catch (IOException e) {
            throw new ZTsdbException("扫描段目录失败: " + e.getMessage(), e);
        }
        return result;
    }

    private void bumpSeqFromName(String fileName) {
        int dash = fileName.lastIndexOf('-');
        int dot = fileName.lastIndexOf('.');
        if (dash < 0 || dot <= dash + 1) return;
        try {
            long n = Long.parseLong(fileName.substring(dash + 1, dot));
            if (n >= nextSegmentSeq) nextSegmentSeq = n + 1;
        } catch (NumberFormatException ignored) {
        }
    }

    // ------------------------------------------------------------------ WAL entry codec

    private static void writeEntry(DataOutputStream out, Entry e) throws IOException {
        writeString(out, e.measurement());
        RawPoint p = e.point();
        out.writeLong(p.timestamp());
        out.writeInt(p.tags().size());
        for (Map.Entry<String, String> t : p.tags().entrySet()) {
            writeString(out, t.getKey());
            writeString(out, t.getValue());
        }
        out.writeInt(p.fields().size());
        for (Map.Entry<String, Object> f : p.fields().entrySet()) {
            writeString(out, f.getKey());
            FieldType type = FieldType.infer(f.getValue());
            out.writeByte(type.ordinal());
            Object v = f.getValue();
            switch (type) {
                case DOUBLE -> out.writeDouble(((Number) v).doubleValue());
                case LONG -> out.writeLong(((Number) v).longValue());
                case STRING -> writeString(out, String.valueOf(v));
                case BOOLEAN -> out.writeBoolean((Boolean) v);
            }
        }
    }

    private static Entry readEntry(DataInputStream in) throws IOException {
        String measurement = readString(in);
        long ts = in.readLong();
        int tagCount = in.readInt();
        if (tagCount < 0 || tagCount > 1_000_000) throw new IOException("标签数非法");
        Map<String, String> tags = new LinkedHashMap<>();
        for (int i = 0; i < tagCount; i++) tags.put(readString(in), readString(in));
        int fieldCount = in.readInt();
        if (fieldCount <= 0 || fieldCount > 1_000_000) throw new IOException("字段数非法");
        Map<String, Object> fields = new LinkedHashMap<>();
        for (int i = 0; i < fieldCount; i++) {
            String name = readString(in);
            int ord = in.readUnsignedByte();
            if (ord >= FieldType.values().length) throw new IOException("字段类型非法");
            FieldType type = FieldType.values()[ord];
            Object v = switch (type) {
                case DOUBLE -> in.readDouble();
                case LONG -> in.readLong();
                case STRING -> readString(in);
                case BOOLEAN -> in.readBoolean();
            };
            fields.put(name, v);
        }
        return new Entry(measurement, new RawPoint(ts, tags, fields));
    }

    private static void writeString(DataOutputStream out, String s) throws IOException {
        if (s == null) {
            out.writeInt(-1);
            return;
        }
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        out.writeInt(b.length);
        out.write(b);
    }

    private static String readString(DataInputStream in) throws IOException {
        int len = in.readInt();
        if (len < 0) return null;
        if (len > 64 * 1024 * 1024) throw new IOException("字符串过长");
        byte[] b = new byte[len];
        in.readFully(b);
        return new String(b, StandardCharsets.UTF_8);
    }
}
