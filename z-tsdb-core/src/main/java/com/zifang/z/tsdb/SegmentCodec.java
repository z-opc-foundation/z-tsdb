package com.zifang.z.tsdb;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.zip.CRC32;

/**
 * 列式压缩段编解码（当前编码 v3，兼容读取 v1 / v2）。
 *
 * <pre>
 * v3 文件布局：
 *   头部   magic(ZTSS) / version=3 / measurement / partitionStart / pointCount / minTs / maxTs / blockCount
 *   数据块 每块最多 BLOCK_SIZE(=256) 个点，列式编码（时间戳 dod + 标签字典 + 字段列，DOUBLE 用 Gorilla 位流）
 *   索引   块索引（每块 minTs/maxTs/点数/偏移/长度/CRC32 + 块内全文 token）+ 段级标签值字典 + 字段类型
 *   尾部   long indexOffset / int indexLength / int indexCrc32
 * </pre>
 *
 * <p>v1/v2 为整文件 CRC32 格式，读取时整段解码（作为“单块 eager 段”加载）。v3 支持只读索引做段级/块级裁剪，
 * 按块懒加载并按块校验 CRC32。</p>
 */
public final class SegmentCodec {
    private static final int MAGIC = 0x5A545353; // ZTSS
    private static final int VERSION_V1 = 1;
    private static final int VERSION_V2 = 2;
    private static final int VERSION = 3;
    private static final int TRAILER_SIZE = 16;

    /** v3 段每个数据块的目标点数。 */
    public static final int BLOCK_SIZE = 256;

    private SegmentCodec() {
    }

    public record Decoded(String measurement, long partitionStart, long minTimestamp, long maxTimestamp,
                          Map<String, FieldType> fieldTypes, List<RawPoint> points) {}

    /** v3 块元数据：时间范围、文件偏移、CRC 与块内各字符串字段的全文 token 集合。 */
    public record BlockMeta(long minTs, long maxTs, int pointCount, long offset, int length, int crc32,
                            Map<String, Set<String>> textTokens) {
        public BlockMeta {
            textTokens = textTokens == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(textTokens));
        }

        public boolean overlaps(long from, long to) {
            return !(maxTs < from || minTs >= to);
        }
    }

    /** v3 段索引（打开时只读这一小段，不加载数据块）。 */
    public record Index(String measurement, long partitionStart, long minTs, long maxTs, int pointCount,
                        List<BlockMeta> blocks, Map<String, List<String>> tagDictionary,
                        Map<String, FieldType> fieldTypes, Map<String, Set<String>> textDictionary,
                        List<String> seriesKeys) {
        public Index {
            blocks = List.copyOf(blocks);
            Map<String, List<String>> tagsCopy = new LinkedHashMap<>();
            for (Map.Entry<String, List<String>> e : tagDictionary.entrySet()) {
                tagsCopy.put(e.getKey(), List.copyOf(e.getValue()));
            }
            tagDictionary = Collections.unmodifiableMap(tagsCopy);
            fieldTypes = Collections.unmodifiableMap(new LinkedHashMap<>(fieldTypes));
            Map<String, Set<String>> textCopy = new LinkedHashMap<>();
            for (Map.Entry<String, Set<String>> e : textDictionary.entrySet()) {
                textCopy.put(e.getKey(), Collections.unmodifiableSet(new LinkedHashSet<>(e.getValue())));
            }
            textDictionary = Collections.unmodifiableMap(textCopy);
            seriesKeys = List.copyOf(seriesKeys == null ? java.util.List.of() : seriesKeys);
        }

        public boolean overlaps(long from, long to) {
            return !(maxTs < from || minTs >= to);
        }
    }

    // ------------------------------------------------------------------ encode (v3)

    public static byte[] encode(String measurement, long partitionStart, List<RawPoint> sourcePoints,
                                Map<String, FieldType> schemaFields) {
        List<RawPoint> points = new ArrayList<>(sourcePoints);
        points.sort(Comparator.comparingLong(RawPoint::timestamp));
        int count = points.size();
        long minTs = count == 0 ? 0L : points.get(0).timestamp();
        long maxTs = count == 0 ? 0L : points.get(count - 1).timestamp();
        int blockCount = (count + BLOCK_SIZE - 1) / BLOCK_SIZE;
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bos);
            out.writeInt(MAGIC);
            out.writeInt(VERSION);
            writeString(out, measurement);
            out.writeLong(partitionStart);
            out.writeInt(count);
            out.writeLong(minTs);
            out.writeLong(maxTs);
            out.writeInt(blockCount);
            out.flush();

            List<BlockMeta> blocks = new ArrayList<>(blockCount);
            for (int b = 0; b < blockCount; b++) {
                int startIdx = b * BLOCK_SIZE;
                int endIdx = Math.min(count, startIdx + BLOCK_SIZE);
                List<RawPoint> sub = points.subList(startIdx, endIdx);
                byte[] blockBytes = encodeBlock(sub);
                long offset = bos.size();
                CRC32 blockCrc = new CRC32();
                blockCrc.update(blockBytes);
                bos.write(blockBytes);
                Map<String, Set<String>> textTokens = collectBlockTextTokens(sub);
                blocks.add(new BlockMeta(sub.get(0).timestamp(), sub.get(sub.size() - 1).timestamp(),
                        sub.size(), offset, blockBytes.length, (int) blockCrc.getValue(), textTokens));
            }

            // 段级索引
            TreeMap<String, TreeSet<String>> tagDict = new TreeMap<>();
            for (RawPoint p : points) {
                for (Map.Entry<String, String> e : p.tags().entrySet()) {
                    tagDict.computeIfAbsent(e.getKey(), k -> new TreeSet<>()).add(e.getValue());
                }
            }
            TreeSet<String> fieldNames = new TreeSet<>();
            for (RawPoint p : points) fieldNames.addAll(p.fields().keySet());
            if (schemaFields != null) fieldNames.addAll(schemaFields.keySet());

            ByteArrayOutputStream idxBos = new ByteArrayOutputStream();
            DataOutputStream idx = new DataOutputStream(idxBos);
            idx.writeInt(blocks.size());
            for (BlockMeta bm : blocks) {
                idx.writeLong(bm.minTs());
                idx.writeLong(bm.maxTs());
                idx.writeInt(bm.pointCount());
                idx.writeLong(bm.offset());
                idx.writeInt(bm.length());
                idx.writeInt(bm.crc32());
                idx.writeInt(bm.textTokens().size());
                for (Map.Entry<String, Set<String>> te : bm.textTokens().entrySet()) {
                    writeString(idx, te.getKey());
                    List<String> toks = new ArrayList<>(te.getValue());
                    Collections.sort(toks);
                    idx.writeInt(toks.size());
                    for (String t : toks) writeString(idx, t);
                }
            }
            idx.writeInt(tagDict.size());
            for (Map.Entry<String, TreeSet<String>> e : tagDict.entrySet()) {
                writeString(idx, e.getKey());
                idx.writeInt(e.getValue().size());
                for (String v : e.getValue()) writeString(idx, v);
            }
            idx.writeInt(fieldNames.size());
            for (String field : fieldNames) {
                writeString(idx, field);
                FieldType type = schemaFields == null ? null : schemaFields.get(field);
                if (type == null) {
                    type = inferFieldType(points, field);
                }
                idx.writeByte(type.ordinal());
            }
            TreeSet<String> seriesKeys = new TreeSet<>();
            for (RawPoint p : points) seriesKeys.add(p.seriesKey());
            idx.writeInt(seriesKeys.size());
            for (String sk : seriesKeys) writeString(idx, sk);
            idx.flush();
            byte[] indexBytes = idxBos.toByteArray();
            long indexOffset = bos.size();
            bos.write(indexBytes);
            CRC32 indexCrc = new CRC32();
            indexCrc.update(indexBytes);
            DataOutputStream trailer = new DataOutputStream(bos);
            trailer.writeLong(indexOffset);
            trailer.writeInt(indexBytes.length);
            trailer.writeInt((int) indexCrc.getValue());
            trailer.flush();
            return bos.toByteArray();
        } catch (IOException e) {
            throw new ZTsdbException("编码段失败: " + e.getMessage(), e);
        }
    }

    private static FieldType inferFieldType(List<RawPoint> points, String field) {
        for (RawPoint p : points) {
            Object v = p.fields().get(field);
            if (v != null) return FieldType.infer(v);
        }
        return FieldType.DOUBLE;
    }

    private static Map<String, Set<String>> collectBlockTextTokens(List<RawPoint> points) {
        Map<String, Set<String>> result = new LinkedHashMap<>();
        for (RawPoint p : points) {
            for (Map.Entry<String, Object> e : p.fields().entrySet()) {
                if (e.getValue() instanceof String s) {
                    Set<String> toks = TextTokenizer.tokenSet(s);
                    if (!toks.isEmpty()) {
                        result.computeIfAbsent(e.getKey(), k -> new LinkedHashSet<>()).addAll(toks);
                    }
                }
            }
        }
        return result;
    }

    private static byte[] encodeBlock(List<RawPoint> points) throws IOException {
        ByteArrayOutputStream bbos = new ByteArrayOutputStream();
        DataOutputStream bout = new DataOutputStream(bbos);
        bout.writeInt(points.size());
        writeColumns(bout, points);
        bout.flush();
        return bbos.toByteArray();
    }

    private static List<RawPoint> decodeBlock(byte[] blockBytes) {
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(blockBytes));
            int count = in.readInt();
            if (count < 0 || count > BLOCK_SIZE) throw new ZTsdbException("块点数非法: " + count);
            return readColumns(in, count, blockBytes.length, VERSION);
        } catch (IOException e) {
            throw new ZTsdbException("段块解码失败: " + e.getMessage(), e);
        }
    }

    // ------------------------------------------------------------------ decode (v1/v2/v3)

    public static Decoded decode(byte[] bytes) {
        if (bytes == null || bytes.length < 8) throw new ZTsdbException("段文件损坏：长度不足");
        try {
            DataInputStream head = new DataInputStream(new ByteArrayInputStream(bytes, 0, 8));
            int magic = head.readInt();
            if (magic != MAGIC) throw new ZTsdbException("段文件魔数错误");
            int version = head.readInt();
            if (version == VERSION) {
                return decodeV3Bytes(bytes);
            }
            if (version == VERSION_V1 || version == VERSION_V2) {
                return decodeLegacyBytes(bytes, version);
            }
            throw new ZTsdbException("不支持的段版本: " + version);
        } catch (IOException e) {
            throw new ZTsdbException("段文件解码失败: " + e.getMessage(), e);
        }
    }

    private static Decoded decodeLegacyBytes(byte[] bytes, int version) {
        int len = bytes.length;
        if (len < 12) throw new ZTsdbException("段文件损坏：长度不足");
        byte[] body = Arrays.copyOf(bytes, len - 4);
        int expected = ((bytes[len - 4] & 0xFF) << 24) | ((bytes[len - 3] & 0xFF) << 16)
                | ((bytes[len - 2] & 0xFF) << 8) | (bytes[len - 1] & 0xFF);
        CRC32 crc = new CRC32();
        crc.update(body);
        if ((int) crc.getValue() != expected) throw new ZTsdbException("段文件 CRC 校验失败");
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(body));
            if (in.readInt() != MAGIC) throw new ZTsdbException("段文件魔数错误");
            int v = in.readInt();
            if (v != version) throw new ZTsdbException("段版本不一致");
            String measurement = readString(in, body.length);
            long partitionStart = in.readLong();
            int count = in.readInt();
            if (count < 0 || count > 100_000_000) throw new ZTsdbException("段文件行数非法: " + count);
            long minTs = 0;
            long maxTs = 0;
            if (version >= VERSION_V2) {
                minTs = in.readLong();
                maxTs = in.readLong();
            }

            long[] timestamps = new long[count];
            if (count > 0) {
                timestamps[0] = readSignedVarLong(in);
                if (count > 1) {
                    long prevDelta = readSignedVarLong(in);
                    timestamps[1] = timestamps[0] + prevDelta;
                    for (int i = 2; i < count; i++) {
                        long dod = readSignedVarLong(in);
                        long delta = prevDelta + dod;
                        timestamps[i] = timestamps[i - 1] + delta;
                        prevDelta = delta;
                    }
                }
            }
            if (version == VERSION_V1 && count > 0) {
                minTs = timestamps[0];
                maxTs = timestamps[count - 1];
            }

            Map<String, String>[] tags = newTagArray(count);
            int tagKeyCount = in.readInt();
            if (tagKeyCount < 0 || tagKeyCount > 1_000_000) throw new ZTsdbException("标签列数非法");
            List<String> tagKeys = new ArrayList<>(tagKeyCount);
            String[][] tagValuesPerKey = new String[tagKeyCount][];
            for (int k = 0; k < tagKeyCount; k++) {
                String key = readString(in, body.length);
                tagKeys.add(key);
                String[] dictAndValues = readTagColumn(in, count, body.length);
                tagValuesPerKey[k] = dictAndValues;
            }
            for (int k = 0; k < tagKeyCount; k++) {
                String key = tagKeys.get(k);
                String[] values = tagValuesPerKey[k];
                for (int i = 0; i < count; i++) {
                    if (values[i] != null) tags[i].put(key, values[i]);
                }
            }

            Map<String, FieldType> fieldTypes = new LinkedHashMap<>();
            Map<String, Object[]> fieldValues = new LinkedHashMap<>();
            int fieldCount = in.readInt();
            if (fieldCount < 0 || fieldCount > 1_000_000) throw new ZTsdbException("字段列数非法");
            for (int f = 0; f < fieldCount; f++) {
                String field = readString(in, body.length);
                int typeOrd = in.readUnsignedByte();
                if (typeOrd >= FieldType.values().length) throw new ZTsdbException("未知字段类型");
                FieldType type = FieldType.values()[typeOrd];
                fieldTypes.put(field, type);
                Object[] values = readFieldColumn(in, count, type, version, body.length);
                fieldValues.put(field, values);
            }

            List<RawPoint> points = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                Map<String, Object> fields = new LinkedHashMap<>();
                for (Map.Entry<String, Object[]> e : fieldValues.entrySet()) {
                    Object val = e.getValue()[i];
                    if (val != null) fields.put(e.getKey(), val);
                }
                points.add(new RawPoint(timestamps[i], tags[i], fields));
            }
            return new Decoded(measurement, partitionStart, minTs, maxTs, fieldTypes, points);
        } catch (IOException e) {
            throw new ZTsdbException("段文件解码失败: " + e.getMessage(), e);
        }
    }

    private static Decoded decodeV3Bytes(byte[] bytes) {
        int len = bytes.length;
        if (len < TRAILER_SIZE + 8) throw new ZTsdbException("段文件损坏：长度不足");
        try {
            // 尾部 + 索引
            ByteBuffer tail = ByteBuffer.wrap(bytes, len - TRAILER_SIZE, TRAILER_SIZE);
            long indexOffset = tail.getLong();
            int indexLength = tail.getInt();
            int indexCrc = tail.getInt();
            if (indexOffset < 8 || indexLength < 0 || indexOffset + indexLength + TRAILER_SIZE != len) {
                throw new ZTsdbException("段文件索引位置非法");
            }
            byte[] indexBytes = Arrays.copyOfRange(bytes, (int) indexOffset, (int) indexOffset + indexLength);
            verifyCrc(indexBytes, indexCrc, "段索引 CRC 校验失败");
            Index raw = parseIndex(indexBytes, len);

            DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
            Header h = readHeader(in, len);
            Index index = new Index(h.measurement, h.partitionStart, h.minTs, h.maxTs, h.count,
                    raw.blocks(), raw.tagDictionary(), raw.fieldTypes(), raw.textDictionary(), raw.seriesKeys());
            validateHeaderAgainstIndex(h, index);

            List<RawPoint> points = new ArrayList<>(index.pointCount());
            for (int b = 0; b < index.blocks().size(); b++) {
                BlockMeta bm = index.blocks().get(b);
                if (bm.offset() < 0 || bm.length() < 0 || bm.offset() + bm.length() > indexOffset) {
                    throw new ZTsdbException("段块偏移越界");
                }
                byte[] blockBytes = Arrays.copyOfRange(bytes, (int) bm.offset(), (int) bm.offset() + bm.length());
                verifyCrc(blockBytes, bm.crc32(), "段块 CRC 校验失败");
                List<RawPoint> block = decodeBlock(blockBytes);
                if (block.size() != bm.pointCount()) throw new ZTsdbException("段块点数与索引不一致");
                points.addAll(block);
            }
            if (points.size() != h.count) throw new ZTsdbException("段点数与头部不一致");
            return new Decoded(h.measurement, h.partitionStart, h.minTs, h.maxTs, index.fieldTypes(), points);
        } catch (IOException e) {
            throw new ZTsdbException("段文件解码失败: " + e.getMessage(), e);
        }
    }

    private record Header(String measurement, long partitionStart, int count, long minTs, long maxTs, int blockCount) {}

    private static Header readHeader(DataInputStream in, int maxBytes) throws IOException {
        if (in.readInt() != MAGIC) throw new ZTsdbException("段文件魔数错误");
        int version = in.readInt();
        if (version != VERSION) throw new ZTsdbException("段版本不是 v3: " + version);
        String measurement = readString(in, maxBytes);
        long partitionStart = in.readLong();
        int count = in.readInt();
        if (count < 0 || count > 100_000_000) throw new ZTsdbException("段文件行数非法: " + count);
        long minTs = in.readLong();
        long maxTs = in.readLong();
        int blockCount = in.readInt();
        int expectedBlocks = (count + BLOCK_SIZE - 1) / BLOCK_SIZE;
        if (blockCount < 0 || blockCount != expectedBlocks) throw new ZTsdbException("段块数量非法: " + blockCount);
        return new Header(measurement, partitionStart, count, minTs, maxTs, blockCount);
    }

    private static void validateHeaderAgainstIndex(Header h, Index idx) {
        if (!h.measurement.equals(idx.measurement) || h.partitionStart != idx.partitionStart()
                || h.count != idx.pointCount() || h.minTs != idx.minTs() || h.maxTs != idx.maxTs()
                || h.blockCount != idx.blocks().size()) {
            throw new ZTsdbException("段头部与索引不一致");
        }
    }

    private static Index parseIndex(byte[] indexBytes, int fileSize) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(indexBytes));
        int blockCount = in.readInt();
        if (blockCount < 0 || blockCount > 10_000_000) throw new ZTsdbException("段索引块数非法");
        List<BlockMeta> blocks = new ArrayList<>(blockCount);
        Map<String, Set<String>> textDict = new LinkedHashMap<>();
        for (int b = 0; b < blockCount; b++) {
            long minTs = in.readLong();
            long maxTs = in.readLong();
            int pointCount = in.readInt();
            long offset = in.readLong();
            int length = in.readInt();
            int crc = in.readInt();
            if (pointCount < 0 || pointCount > BLOCK_SIZE || offset < 0 || length < 0 || offset + length > fileSize) {
                throw new ZTsdbException("段块元数据非法");
            }
            int textFieldCount = in.readInt();
            if (textFieldCount < 0 || textFieldCount > 100_000) throw new ZTsdbException("块文本索引列数非法");
            Map<String, Set<String>> blockTokens = new LinkedHashMap<>();
            for (int t = 0; t < textFieldCount; t++) {
                String field = readString(in, indexBytes.length);
                int tokenCount = in.readInt();
                if (tokenCount < 0 || tokenCount > 10_000_000) throw new ZTsdbException("块文本 token 数非法");
                Set<String> toks = new LinkedHashSet<>();
                for (int k = 0; k < tokenCount; k++) toks.add(readString(in, indexBytes.length));
                blockTokens.put(field, toks);
                textDict.computeIfAbsent(field, k -> new LinkedHashSet<>()).addAll(toks);
            }
            blocks.add(new BlockMeta(minTs, maxTs, pointCount, offset, length, crc, blockTokens));
        }
        int tagKeyCount = in.readInt();
        if (tagKeyCount < 0 || tagKeyCount > 1_000_000) throw new ZTsdbException("段标签字典列数非法");
        Map<String, List<String>> tagDict = new LinkedHashMap<>();
        for (int k = 0; k < tagKeyCount; k++) {
            String key = readString(in, indexBytes.length);
            int valueCount = in.readInt();
            if (valueCount < 0 || valueCount > 10_000_000) throw new ZTsdbException("段标签值数量非法");
            List<String> vals = new ArrayList<>(valueCount);
            for (int v = 0; v < valueCount; v++) vals.add(readString(in, indexBytes.length));
            tagDict.put(key, vals);
        }
        int fieldCount = in.readInt();
        if (fieldCount < 0 || fieldCount > 1_000_000) throw new ZTsdbException("段字段数量非法");
        Map<String, FieldType> fieldTypes = new LinkedHashMap<>();
        for (int f = 0; f < fieldCount; f++) {
            String field = readString(in, indexBytes.length);
            int ord = in.readUnsignedByte();
            if (ord >= FieldType.values().length) throw new ZTsdbException("未知字段类型");
            fieldTypes.put(field, FieldType.values()[ord]);
        }
        int seriesCount = in.readInt();
        if (seriesCount < 0 || seriesCount > 10_000_000) throw new ZTsdbException("段序列数量非法");
        List<String> seriesKeys = new ArrayList<>(seriesCount);
        for (int i = 0; i < seriesCount; i++) seriesKeys.add(readString(in, indexBytes.length));
        // 索引解析由 CRC 保护，但这里仍检查基本一致性
        int minCount = 0;
        long minTs = Long.MAX_VALUE;
        long maxTs = Long.MIN_VALUE;
        for (BlockMeta bm : blocks) {
            minCount += bm.pointCount();
            if (bm.minTs() < minTs) minTs = bm.minTs();
            if (bm.maxTs() > maxTs) maxTs = bm.maxTs();
        }
        if (in.available() != 0) throw new ZTsdbException("段索引尾部存在多余字节");
        return new Index(null, 0, blocks.isEmpty() ? 0 : minTs, blocks.isEmpty() ? 0 : maxTs, minCount,
                blocks, tagDict, fieldTypes, textDict, seriesKeys);
    }

    /** 从文件读取 v3 索引；若文件是 v1/v2 旧格式返回 null（调用方整段解码）。 */
    static Index tryReadIndex(Path path) {
        try {
            long size = Files.size(path);
            if (size < 8) throw new ZTsdbException("段文件损坏：长度不足: " + path.getFileName());
            try (FileChannel ch = FileChannel.open(path, StandardOpenOption.READ)) {
                ByteBuffer headBuf = ByteBuffer.allocate(8);
                readFully(ch, headBuf, 0);
                headBuf.flip();
                int magic = headBuf.getInt();
                if (magic != MAGIC) throw new ZTsdbException("段文件魔数错误: " + path.getFileName());
                int version = headBuf.getInt();
                if (version == VERSION_V1 || version == VERSION_V2) return null;
                if (version != VERSION) throw new ZTsdbException("不支持的段版本: " + version);
                if (size < TRAILER_SIZE + 8) throw new ZTsdbException("段文件损坏：长度不足");

                DataInputStream in = new DataInputStream(Channels.newInputStream(ch));
                Header h = readHeader(in, (int) Math.min(Integer.MAX_VALUE, size));

                ByteBuffer tail = ByteBuffer.allocate(TRAILER_SIZE);
                readFully(ch, tail, size - TRAILER_SIZE);
                tail.flip();
                long indexOffset = tail.getLong();
                int indexLength = tail.getInt();
                int indexCrc = tail.getInt();
                if (indexOffset < 8 || indexLength < 0 || indexOffset + indexLength + TRAILER_SIZE != size) {
                    throw new ZTsdbException("段文件索引位置非法: " + path.getFileName());
                }
                if (indexLength > 256 * 1024 * 1024) throw new ZTsdbException("段索引过大");
                ByteBuffer idxBuf = ByteBuffer.allocate(indexLength);
                readFully(ch, idxBuf, indexOffset);
                byte[] indexBytes = idxBuf.array();
                verifyCrc(indexBytes, indexCrc, "段索引 CRC 校验失败");
                Index raw = parseIndex(indexBytes, (int) Math.min(Integer.MAX_VALUE, size));
                Index index = new Index(h.measurement, h.partitionStart, h.minTs, h.maxTs, h.count,
                        raw.blocks(), raw.tagDictionary(), raw.fieldTypes(), raw.textDictionary(), raw.seriesKeys());
                validateHeaderAgainstIndex(h, index);
                return index;
            }
        } catch (IOException e) {
            throw new ZTsdbException("读取段索引失败 " + path.getFileName() + ": " + e.getMessage(), e);
        }
    }

    /** 按索引读取并解码单个块（校验块 CRC）。 */
    static List<RawPoint> readBlock(Path path, BlockMeta meta) {
        try {
            if (meta.length() < 0 || meta.length() > 512 * 1024 * 1024) throw new ZTsdbException("段块长度非法");
            byte[] buf = new byte[meta.length()];
            try (FileChannel ch = FileChannel.open(path, StandardOpenOption.READ)) {
                ByteBuffer bb = ByteBuffer.wrap(buf);
                readFully(ch, bb, meta.offset());
            }
            verifyCrc(buf, meta.crc32(), "段块 CRC 校验失败");
            List<RawPoint> pts = decodeBlock(buf);
            if (pts.size() != meta.pointCount()) throw new ZTsdbException("段块点数与索引不一致");
            return pts;
        } catch (IOException e) {
            throw new ZTsdbException("读取段块失败 " + path.getFileName() + ": " + e.getMessage(), e);
        }
    }

    private static void readFully(FileChannel ch, ByteBuffer buf, long position) throws IOException {
        long pos = position;
        while (buf.hasRemaining()) {
            int n = ch.read(buf, pos);
            if (n < 0) throw new IOException("意外的文件结尾");
            pos += n;
        }
    }

    private static void verifyCrc(byte[] data, int expected, String message) {
        CRC32 crc = new CRC32();
        crc.update(data);
        if ((int) crc.getValue() != expected) throw new ZTsdbException(message);
    }

    // ------------------------------------------------------------------ columns encode/decode

    private static void writeColumns(DataOutputStream out, List<RawPoint> points) throws IOException {
        int count = points.size();
        // timestamps: delta-of-delta
        if (count > 0) {
            long prev = points.get(0).timestamp();
            writeSignedVarLong(out, prev);
            if (count > 1) {
                long prevDelta = points.get(1).timestamp() - prev;
                writeSignedVarLong(out, prevDelta);
                prev = points.get(1).timestamp();
                for (int i = 2; i < count; i++) {
                    long ts = points.get(i).timestamp();
                    long delta = ts - prev;
                    long dod = delta - prevDelta;
                    writeSignedVarLong(out, dod);
                    prevDelta = delta;
                    prev = ts;
                }
            }
        }

        // tags
        Set<String> tagKeys = new LinkedHashSet<>();
        for (RawPoint p : points) tagKeys.addAll(p.tags().keySet());
        List<String> sortedTagKeys = new ArrayList<>(tagKeys);
        sortedTagKeys.sort(String::compareTo);
        out.writeInt(sortedTagKeys.size());
        for (String key : sortedTagKeys) {
            writeString(out, key);
            Map<String, Integer> dict = new LinkedHashMap<>();
            for (RawPoint p : points) {
                String v = p.tags().get(key);
                if (v != null && !dict.containsKey(v)) dict.put(v, dict.size());
            }
            out.writeInt(dict.size());
            for (String v : dict.keySet()) writeString(out, v);
            for (RawPoint p : points) {
                String v = p.tags().get(key);
                if (v == null) writeUnsignedVarLong(out, 0);
                else writeUnsignedVarLong(out, dict.get(v) + 1L);
            }
        }

        // fields
        Set<String> fieldNames = new LinkedHashSet<>();
        for (RawPoint p : points) fieldNames.addAll(p.fields().keySet());
        List<String> sortedFields = new ArrayList<>(fieldNames);
        sortedFields.sort(String::compareTo);
        out.writeInt(sortedFields.size());
        for (String field : sortedFields) {
            FieldType type = FieldType.infer(points.stream().map(p -> p.fields().get(field))
                    .filter(v -> v != null).findFirst().orElseThrow());
            writeString(out, field);
            out.writeByte(type.ordinal());
            int presentCount = 0;
            byte[] presence = new byte[(count + 7) / 8];
            List<Object> present = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                Object v = points.get(i).fields().get(field);
                if (v != null) {
                    presence[i >> 3] |= (byte) (1 << (i & 7));
                    presentCount++;
                    present.add(v);
                }
            }
            out.writeInt(presentCount);
            out.write(presence);
            switch (type) {
                case DOUBLE -> {
                    byte[] encoded = encodeDoubles(present, presentCount);
                    out.writeInt(encoded.length);
                    out.write(encoded);
                }
                case LONG -> {
                    long prev = 0;
                    for (Object v : present) {
                        long n = ((Number) v).longValue();
                        writeSignedVarLong(out, n - prev);
                        prev = n;
                    }
                }
                case STRING -> {
                    Map<String, Integer> dict = new LinkedHashMap<>();
                    for (Object v : present) {
                        String s = String.valueOf(v);
                        if (!dict.containsKey(s)) dict.put(s, dict.size());
                    }
                    out.writeInt(dict.size());
                    for (String s : dict.keySet()) writeString(out, s);
                    for (Object v : present) writeUnsignedVarLong(out, dict.get(String.valueOf(v)));
                }
                case BOOLEAN -> {
                    byte[] bits = new byte[(presentCount + 7) / 8];
                    for (int i = 0; i < presentCount; i++) {
                        if (Boolean.TRUE.equals(present.get(i))) bits[i >> 3] |= (byte) (1 << (i & 7));
                    }
                    out.write(bits);
                }
            }
        }
    }

    private static List<RawPoint> readColumns(DataInputStream in, int count, int maxBytes, int version) throws IOException {
        long[] timestamps = new long[count];
        if (count > 0) {
            timestamps[0] = readSignedVarLong(in);
            if (count > 1) {
                long prevDelta = readSignedVarLong(in);
                timestamps[1] = timestamps[0] + prevDelta;
                for (int i = 2; i < count; i++) {
                    long dod = readSignedVarLong(in);
                    long delta = prevDelta + dod;
                    timestamps[i] = timestamps[i - 1] + delta;
                    prevDelta = delta;
                }
            }
        }

        Map<String, String>[] tags = newTagArray(count);
        int tagKeyCount = in.readInt();
        if (tagKeyCount < 0 || tagKeyCount > 1_000_000) throw new ZTsdbException("标签列数非法");
        List<String> tagKeys = new ArrayList<>(tagKeyCount);
        String[][] tagValuesPerKey = new String[tagKeyCount][];
        for (int k = 0; k < tagKeyCount; k++) {
            String key = readString(in, maxBytes);
            tagKeys.add(key);
            tagValuesPerKey[k] = readTagColumn(in, count, maxBytes);
        }
        for (int k = 0; k < tagKeyCount; k++) {
            String key = tagKeys.get(k);
            String[] values = tagValuesPerKey[k];
            for (int i = 0; i < count; i++) {
                if (values[i] != null) tags[i].put(key, values[i]);
            }
        }

        Map<String, Object[]> fieldValues = new LinkedHashMap<>();
        int fieldCount = in.readInt();
        if (fieldCount < 0 || fieldCount > 1_000_000) throw new ZTsdbException("字段列数非法");
        for (int f = 0; f < fieldCount; f++) {
            String field = readString(in, maxBytes);
            int typeOrd = in.readUnsignedByte();
            if (typeOrd >= FieldType.values().length) throw new ZTsdbException("未知字段类型");
            FieldType type = FieldType.values()[typeOrd];
            fieldValues.put(field, readFieldColumn(in, count, type, version, maxBytes));
        }

        List<RawPoint> points = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            Map<String, Object> fields = new LinkedHashMap<>();
            for (Map.Entry<String, Object[]> e : fieldValues.entrySet()) {
                Object val = e.getValue()[i];
                if (val != null) fields.put(e.getKey(), val);
            }
            points.add(new RawPoint(timestamps[i], tags[i], fields));
        }
        return points;
    }

    private static String[] readTagColumn(DataInputStream in, int count, int maxBytes) throws IOException {
        int dictSize = in.readInt();
        if (dictSize < 0 || dictSize > count + 1) throw new ZTsdbException("标签字典大小非法");
        String[] dict = new String[dictSize];
        for (int d = 0; d < dictSize; d++) dict[d] = readString(in, maxBytes);
        String[] values = new String[count];
        for (int i = 0; i < count; i++) {
            long idx = readUnsignedVarLong(in);
            if (idx == 0) continue;
            int di = (int) idx - 1;
            if (di < 0 || di >= dict.length) throw new ZTsdbException("标签字典下标越界");
            values[i] = dict[di];
        }
        return values;
    }

    private static Object[] readFieldColumn(DataInputStream in, int count, FieldType type, int version, int maxBytes)
            throws IOException {
        int presentCount = in.readInt();
        if (presentCount < 0 || presentCount > count) throw new ZTsdbException("字段 presence 非法");
        int presenceLen = (count + 7) / 8;
        byte[] presence = new byte[presenceLen];
        in.readFully(presence);
        int actualPresent = 0;
        boolean[] presentMask = new boolean[count];
        for (int i = 0; i < count; i++) {
            if ((presence[i >> 3] & (1 << (i & 7))) != 0) {
                presentMask[i] = true;
                actualPresent++;
            }
        }
        if (actualPresent != presentCount) throw new ZTsdbException("presence 位图计数不一致");
        Object[] values = new Object[count];
        switch (type) {
            case DOUBLE -> {
                if (version >= VERSION_V2) {
                    int byteLen = in.readInt();
                    if (byteLen < 0 || byteLen > maxBytes) throw new ZTsdbException("double 位流长度非法");
                    byte[] enc = new byte[byteLen];
                    in.readFully(enc);
                    double[] decoded = decodeDoubles(enc, presentCount);
                    int p = 0;
                    for (int i = 0; i < count; i++) {
                        if (!presentMask[i]) continue;
                        values[i] = decoded[p++];
                    }
                } else {
                    long prevBits = 0;
                    for (int i = 0; i < count; i++) {
                        if (!presentMask[i]) continue;
                        long xor = readUnsignedVarLong(in);
                        long bits = prevBits ^ xor;
                        values[i] = Double.longBitsToDouble(bits);
                        prevBits = bits;
                    }
                }
            }
            case LONG -> {
                long prev = 0;
                for (int i = 0; i < count; i++) {
                    if (!presentMask[i]) continue;
                    long delta = readSignedVarLong(in);
                    long v = prev + delta;
                    values[i] = v;
                    prev = v;
                }
            }
            case STRING -> {
                int dictSize = in.readInt();
                if (dictSize < 0 || dictSize > presentCount + 1) throw new ZTsdbException("字符串字典大小非法");
                String[] dict = new String[dictSize];
                for (int d = 0; d < dictSize; d++) dict[d] = readString(in, maxBytes);
                for (int i = 0; i < count; i++) {
                    if (!presentMask[i]) continue;
                    long idx = readUnsignedVarLong(in);
                    if (idx < 0 || idx >= dict.length) throw new ZTsdbException("字符串字典下标越界");
                    values[i] = dict[(int) idx];
                }
            }
            case BOOLEAN -> {
                byte[] bits = new byte[(presentCount + 7) / 8];
                in.readFully(bits);
                int p = 0;
                for (int i = 0; i < count; i++) {
                    if (!presentMask[i]) continue;
                    values[i] = (bits[p >> 3] & (1 << (p & 7))) != 0;
                    p++;
                }
            }
        }
        return values;
    }

    // ------------------------------------------------------------------ Gorilla double

    private static byte[] encodeDoubles(List<Object> present, int presentCount) {
        BitWriter bw = new BitWriter();
        if (presentCount > 0) {
            long prev = Double.doubleToLongBits(((Number) present.get(0)).doubleValue());
            bw.writeBits(prev, 64);
            int prevLeading = -1;
            int prevTrailing = -1;
            for (int i = 1; i < presentCount; i++) {
                long bits = Double.doubleToLongBits(((Number) present.get(i)).doubleValue());
                long xor = bits ^ prev;
                if (xor == 0) {
                    bw.writeBit(0);
                } else {
                    bw.writeBit(1);
                    int leading = Long.numberOfLeadingZeros(xor);
                    int trailing = Long.numberOfTrailingZeros(xor);
                    if (prevLeading >= 0 && leading >= prevLeading && trailing >= prevTrailing) {
                        bw.writeBit(0);
                        int length = 64 - prevLeading - prevTrailing;
                        bw.writeBits(bits >>> prevTrailing, length);
                    } else {
                        bw.writeBit(1);
                        int cappedLeading = Math.min(leading, 31);
                        int length = 64 - cappedLeading - trailing;
                        bw.writeBits(cappedLeading, 5);
                        bw.writeBits(length - 1, 6);
                        bw.writeBits(bits >>> trailing, length);
                        prevLeading = cappedLeading;
                        prevTrailing = trailing;
                    }
                }
                prev = bits;
            }
        }
        return bw.finish();
    }

    private static double[] decodeDoubles(byte[] data, int count) {
        double[] out = new double[count];
        if (count == 0) return out;
        BitReader br = new BitReader(data);
        long prev = br.readBits(64);
        out[0] = Double.longBitsToDouble(prev);
        int prevLeading = -1;
        int prevTrailing = -1;
        for (int i = 1; i < count; i++) {
            int control = br.readBit();
            long bits;
            if (control == 0) {
                bits = prev;
            } else {
                int second = br.readBit();
                if (second == 0) {
                    if (prevLeading < 0) throw new ZTsdbException("double 位流窗口状态非法");
                    int length = 64 - prevLeading - prevTrailing;
                    long meaningful = br.readBits(length);
                    bits = mergeWindow(prev, meaningful, prevTrailing, length);
                } else {
                    int leading = (int) br.readBits(5);
                    int length = (int) br.readBits(6) + 1;
                    int trailing = 64 - leading - length;
                    if (trailing < 0) throw new ZTsdbException("double 位流窗口非法");
                    long meaningful = br.readBits(length);
                    bits = mergeWindow(prev, meaningful, trailing, length);
                    prevLeading = leading;
                    prevTrailing = trailing;
                }
            }
            out[i] = Double.longBitsToDouble(bits);
            prev = bits;
        }
        return out;
    }

    private static long mergeWindow(long prev, long meaningful, int trailing, int length) {
        long mask = length >= 64 ? -1L : ((1L << length) - 1);
        return (prev & ~(mask << trailing)) | ((meaningful & mask) << trailing);
    }

    private static final class BitWriter {
        private byte[] buf = new byte[64];
        private int len;
        private int current;
        private int bits;

        void writeBit(int bit) {
            current = (current << 1) | (bit & 1);
            if (++bits == 8) flushByte();
        }

        void writeBits(long value, int count) {
            for (int i = count - 1; i >= 0; i--) writeBit((int) ((value >>> i) & 1L));
        }

        private void flushByte() {
            if (len == buf.length) buf = Arrays.copyOf(buf, buf.length * 2);
            buf[len++] = (byte) current;
            current = 0;
            bits = 0;
        }

        byte[] finish() {
            if (bits > 0) {
                current <<= (8 - bits);
                flushByte();
            }
            return Arrays.copyOf(buf, len);
        }
    }

    private static final class BitReader {
        private final byte[] data;
        private int pos;
        private int bitIndex;

        BitReader(byte[] data) {
            this.data = data;
        }

        int readBit() {
            if (pos >= data.length) throw new ZTsdbException("double 位流越界");
            int bit = (data[pos] >>> (7 - bitIndex)) & 1;
            if (++bitIndex == 8) {
                bitIndex = 0;
                pos++;
            }
            return bit;
        }

        long readBits(int count) {
            long r = 0;
            for (int i = 0; i < count; i++) r = (r << 1) | readBit();
            return r;
        }
    }

    // ------------------------------------------------------------------ helpers

    @SuppressWarnings("unchecked")
    private static Map<String, String>[] newTagArray(int count) {
        Map<String, String>[] arr = new Map[count];
        for (int i = 0; i < count; i++) arr[i] = new LinkedHashMap<>();
        return arr;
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

    private static String readString(DataInputStream in, int maxBytes) throws IOException {
        int len = in.readInt();
        if (len < 0) return null;
        if (len > maxBytes) throw new ZTsdbException("字符串长度非法: " + len);
        byte[] b = new byte[len];
        in.readFully(b);
        return new String(b, StandardCharsets.UTF_8);
    }

    static void writeUnsignedVarLong(DataOutputStream out, long v) throws IOException {
        while ((v & ~0x7FL) != 0) {
            out.writeByte((int) ((v & 0x7F) | 0x80));
            v >>>= 7;
        }
        out.writeByte((int) v);
    }

    static long readUnsignedVarLong(DataInputStream in) throws IOException {
        long result = 0;
        int shift = 0;
        while (true) {
            int b = in.readUnsignedByte();
            result |= (long) (b & 0x7F) << shift;
            if ((b & 0x80) == 0) break;
            shift += 7;
            if (shift > 63) throw new ZTsdbException("varint 过长");
        }
        return result;
    }

    static void writeSignedVarLong(DataOutputStream out, long v) throws IOException {
        writeUnsignedVarLong(out, (v << 1) ^ (v >> 63));
    }

    static long readSignedVarLong(DataInputStream in) throws IOException {
        long raw = readUnsignedVarLong(in);
        return (raw >>> 1) ^ -(raw & 1);
    }
}
