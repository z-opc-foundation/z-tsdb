package com.zifang.z.tsdb;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.zip.CRC32;

/**
 * 列式压缩段编解码：
 * 时间戳 delta-of-delta zigzag varint；标签字典+索引；字段 presence 位图；
 * DOUBLE 按位异或 varint、LONG 差值 varint、STRING 字典、BOOLEAN 位图。
 */
public final class SegmentCodec {
    private static final int MAGIC = 0x5A545353; // ZTSS
    private static final int VERSION = 1;

    private SegmentCodec() {
    }

    public record Decoded(String measurement, long partitionStart,
                          Map<String, FieldType> fieldTypes, List<RawPoint> points) {}

    public static byte[] encode(String measurement, long partitionStart, List<RawPoint> sourcePoints,
                                Map<String, FieldType> schemaFields) {
        List<RawPoint> points = new ArrayList<>(sourcePoints);
        points.sort(Comparator.comparingLong(RawPoint::timestamp));
        int count = points.size();
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bos);
            out.writeInt(MAGIC);
            out.writeInt(VERSION);
            writeString(out, measurement);
            out.writeLong(partitionStart);
            out.writeInt(count);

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
                FieldType type = schemaFields.get(field);
                if (type == null) type = FieldType.infer(points.stream().map(p -> p.fields().get(field))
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
                        long prevBits = 0;
                        for (Object v : present) {
                            double d = ((Number) v).doubleValue();
                            long bits = Double.doubleToLongBits(d);
                            writeUnsignedVarLong(out, bits ^ prevBits);
                            prevBits = bits;
                        }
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
            out.flush();
            byte[] body = bos.toByteArray();
            CRC32 crc = new CRC32();
            crc.update(body);
            byte[] result = Arrays.copyOf(body, body.length + 4);
            int crcVal = (int) crc.getValue();
            result[body.length] = (byte) (crcVal >>> 24);
            result[body.length + 1] = (byte) (crcVal >>> 16);
            result[body.length + 2] = (byte) (crcVal >>> 8);
            result[body.length + 3] = (byte) crcVal;
            return result;
        } catch (IOException e) {
            throw new ZTsdbException("编码段失败: " + e.getMessage(), e);
        }
    }

    public static Decoded decode(byte[] bytes) {
        if (bytes == null || bytes.length < 4) throw new ZTsdbException("段文件损坏：长度不足");
        int len = bytes.length;
        byte[] body = Arrays.copyOf(bytes, len - 4);
        int expected = ((bytes[len - 4] & 0xFF) << 24) | ((bytes[len - 3] & 0xFF) << 16)
                | ((bytes[len - 2] & 0xFF) << 8) | (bytes[len - 1] & 0xFF);
        CRC32 crc = new CRC32();
        crc.update(body);
        if ((int) crc.getValue() != expected) throw new ZTsdbException("段文件 CRC 校验失败");
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(body));
            if (in.readInt() != MAGIC) throw new ZTsdbException("段文件魔数错误");
            int version = in.readInt();
            if (version != VERSION) throw new ZTsdbException("不支持的段版本: " + version);
            String measurement = readString(in, body.length);
            long partitionStart = in.readLong();
            int count = in.readInt();
            if (count < 0 || count > 100_000_000) throw new ZTsdbException("段文件行数非法: " + count);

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
                String key = readString(in, body.length);
                tagKeys.add(key);
                int dictSize = in.readInt();
                if (dictSize < 0 || dictSize > count + 1) throw new ZTsdbException("标签字典大小非法");
                String[] dict = new String[dictSize];
                for (int d = 0; d < dictSize; d++) dict[d] = readString(in, body.length);
                String[] values = new String[count];
                for (int i = 0; i < count; i++) {
                    long idx = readUnsignedVarLong(in);
                    if (idx == 0) continue;
                    int di = (int) idx - 1;
                    if (di < 0 || di >= dict.length) throw new ZTsdbException("标签字典下标越界");
                    values[i] = dict[di];
                }
                tagValuesPerKey[k] = values;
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
                // 用写入的 presentCount 与位图实际数视为同一来源，按 presentCount 读取
                if (actualPresent != presentCount) throw new ZTsdbException("presence 位图计数不一致");
                Object[] values = new Object[count];
                switch (type) {
                    case DOUBLE -> {
                        long prevBits = 0;
                        int p = 0;
                        for (int i = 0; i < count; i++) {
                            if (!presentMask[i]) continue;
                            long xor = readUnsignedVarLong(in);
                            long bits = prevBits ^ xor;
                            values[i] = Double.longBitsToDouble(bits);
                            prevBits = bits;
                            p++;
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
                        for (int d = 0; d < dictSize; d++) dict[d] = readString(in, body.length);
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
                fieldValues.put(field, values);
            }

            List<RawPoint> points = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                Map<String, Object> fields = new LinkedHashMap<>();
                for (Map.Entry<String, Object[]> e : fieldValues.entrySet()) {
                    Object v = e.getValue()[i];
                    if (v != null) fields.put(e.getKey(), v);
                }
                points.add(new RawPoint(timestamps[i], tags[i], fields));
            }
            return new Decoded(measurement, partitionStart, fieldTypes, points);
        } catch (IOException e) {
            throw new ZTsdbException("段文件解码失败: " + e.getMessage(), e);
        }
    }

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
        byte[] b = s.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        out.writeInt(b.length);
        out.write(b);
    }

    private static String readString(DataInputStream in, int maxBytes) throws IOException {
        int len = in.readInt();
        if (len < 0) return null;
        if (len > maxBytes) throw new ZTsdbException("字符串长度非法: " + len);
        byte[] b = new byte[len];
        in.readFully(b);
        return new String(b, java.nio.charset.StandardCharsets.UTF_8);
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
