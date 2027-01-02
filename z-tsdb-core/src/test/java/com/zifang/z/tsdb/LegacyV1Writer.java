package com.zifang.z.tsdb;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.zip.CRC32;

/**
 * 测试用：按 1.0.0 的段格式（version=1：无 min/max 头、DOUBLE 用 xor varint）生成旧段文件，
 * 用来验证无 manifest 旧目录的迁移路径。
 */
final class LegacyV1Writer {
    private LegacyV1Writer() {
    }

    static byte[] encode(String measurement, long partitionStart, List<RawPoint> sourcePoints,
                         Map<String, FieldType> schemaFields) {
        List<RawPoint> points = new ArrayList<>(sourcePoints);
        points.sort(Comparator.comparingLong(RawPoint::timestamp));
        int count = points.size();
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bos);
            out.writeInt(0x5A545353);
            out.writeInt(1);
            writeString(out, measurement);
            out.writeLong(partitionStart);
            out.writeInt(count);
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
                        writeSignedVarLong(out, delta - prevDelta);
                        prevDelta = delta;
                        prev = ts;
                    }
                }
            }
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
                    writeUnsignedVarLong(out, v == null ? 0 : dict.get(v) + 1L);
                }
            }
            Set<String> fieldNames = new LinkedHashSet<>();
            for (RawPoint p : points) fieldNames.addAll(p.fields().keySet());
            List<String> sortedFields = new ArrayList<>(fieldNames);
            sortedFields.sort(String::compareTo);
            out.writeInt(sortedFields.size());
            for (String field : sortedFields) {
                FieldType type = schemaFields.get(field);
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
                            long bits = Double.doubleToLongBits(((Number) v).doubleValue());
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
            byte[] result = new byte[body.length + 4];
            System.arraycopy(body, 0, result, 0, body.length);
            int v = (int) crc.getValue();
            result[body.length] = (byte) (v >>> 24);
            result[body.length + 1] = (byte) (v >>> 16);
            result[body.length + 2] = (byte) (v >>> 8);
            result[body.length + 3] = (byte) v;
            return result;
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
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

    private static void writeUnsignedVarLong(DataOutputStream out, long v) throws IOException {
        while ((v & ~0x7FL) != 0) {
            out.writeByte((int) ((v & 0x7F) | 0x80));
            v >>>= 7;
        }
        out.writeByte((int) v);
    }

    private static void writeSignedVarLong(DataOutputStream out, long v) throws IOException {
        writeUnsignedVarLong(out, (v << 1) ^ (v >> 63));
    }
}
