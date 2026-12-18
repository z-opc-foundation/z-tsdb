package com.zifang.z.tsdb;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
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
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import java.util.zip.CRC32;

/**
 * 时序持久化：WAL 帧（CRC32）+ 列式段文件（临时文件 + fsync + 原子改名）。
 */
final class TsStorage {
    private static final int WAL_MAGIC = 0x5A545357; // ZTSW
    private static final AtomicLong SEG_SEQ = new AtomicLong();

    record Entry(String measurement, RawPoint point) {}

    record SegmentFileData(Path path, String measurement, long partitionStart, List<RawPoint> points) {}

    private final Path dir;
    private final Path walPath;
    private final Path segmentsDir;
    private final boolean inMemory;
    private final boolean sync;

    TsStorage(Path dir, boolean inMemory, boolean sync) {
        this.dir = dir;
        this.inMemory = inMemory;
        this.sync = sync;
        this.walPath = dir == null ? null : dir.resolve("wal.log");
        this.segmentsDir = dir == null ? null : dir.resolve("segments");
        if (!inMemory) {
            try {
                Files.createDirectories(segmentsDir);
                if (!Files.exists(walPath)) Files.createFile(walPath);
            } catch (IOException e) {
                throw new ZTsdbException("初始化时序存储失败: " + dir, e);
            }
        }
    }

    boolean inMemory() {
        return inMemory;
    }

    List<Entry> loadWal() {
        if (inMemory || !Files.exists(walPath)) return List.of();
        try {
            byte[] all = Files.readAllBytes(walPath);
            List<Entry> entries = new ArrayList<>();
            int pos = 0;
            int lastGood = 0;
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

    List<SegmentFileData> loadSegments() {
        if (inMemory || !Files.isDirectory(segmentsDir)) return List.of();
        List<SegmentFileData> result = new ArrayList<>();
        try (Stream<Path> files = Files.list(segmentsDir)) {
            List<Path> segFiles = files.filter(p -> p.getFileName().toString().endsWith(".zts"))
                    .sorted(Comparator.comparing(Path::toString)).toList();
            for (Path p : segFiles) {
                byte[] bytes = Files.readAllBytes(p);
                SegmentCodec.Decoded decoded;
                try {
                    decoded = SegmentCodec.decode(bytes);
                } catch (RuntimeException e) {
                    throw new ZTsdbException("加载段文件失败 " + p.getFileName() + ": " + e.getMessage(), e);
                }
                result.add(new SegmentFileData(p, decoded.measurement(), decoded.partitionStart(), decoded.points()));
            }
        } catch (IOException e) {
            throw new ZTsdbException("扫描段目录失败: " + e.getMessage(), e);
        }
        return result;
    }

    Path writeSegment(String measurement, long partitionStart, List<RawPoint> points, Map<String, FieldType> schemaFields) {
        if (inMemory) return null;
        byte[] bytes = SegmentCodec.encode(measurement, partitionStart, points, schemaFields);
        long seq = SEG_SEQ.incrementAndGet();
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
            try { Files.deleteIfExists(tmp); } catch (IOException ignored) {}
            throw new ZTsdbException("写段文件失败: " + e.getMessage(), e);
        }
    }

    void deleteSegment(Path path) {
        if (path == null) return;
        try {
            Files.deleteIfExists(path);
        } catch (IOException e) {
            throw new ZTsdbException("删除段文件失败: " + path + ": " + e.getMessage(), e);
        }
    }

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
