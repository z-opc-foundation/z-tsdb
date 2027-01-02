package com.zifang.z.tsdb;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

class SegmentCodecTest {

    private static Map<String, String> tags(Object... kv) {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], (String) kv[i + 1]);
        return m;
    }

    private static Map<String, Object> fields(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
        return m;
    }

    @Test
    void gorillaDoublesRoundTripEdgeValuesAndRandomBits() {
        List<RawPoint> points = new ArrayList<>();
        double[] edges = {Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, -0.0, 0.0,
                -1.0, 1.0, Double.MAX_VALUE, Double.MIN_VALUE, 1e-300, 1e300, 3.141592653589793,
                42.0, 42.0, 42.0, 100.00000000000001, 100.0, 100.0, -7.25, 1e10, 1e10 + 1e-6};
        for (int i = 0; i < edges.length; i++) {
            points.add(new RawPoint(i * 1000L, tags("h", "a"), fields("v", edges[i])));
        }
        Random random = new Random(20270102L);
        for (int i = 0; i < 500; i++) {
            double d = Double.longBitsToDouble(random.nextLong());
            points.add(new RawPoint(100_000L + i * 500L, tags("h", i % 3 == 0 ? "b" : "a"), fields("v", d)));
        }
        Map<String, FieldType> schema = Map.of("v", FieldType.DOUBLE);
        byte[] bytes = SegmentCodec.encode("metric", 0L, points, schema);
        SegmentCodec.Decoded decoded = SegmentCodec.decode(bytes);
        assertEquals("metric", decoded.measurement());
        assertEquals(0L, decoded.partitionStart());
        assertEquals(points.size(), decoded.points().size());
        assertEquals(0L, decoded.minTimestamp());
        assertEquals(points.get(points.size() - 1).timestamp(), decoded.maxTimestamp());
        assertEquals(FieldType.DOUBLE, decoded.fieldTypes().get("v"));
        for (int i = 0; i < points.size(); i++) {
            RawPoint expected = points.get(i);
            RawPoint actual = decoded.points().get(i);
            assertEquals(expected.timestamp(), actual.timestamp(), "ts at " + i);
            double e = ((Number) expected.field("v")).doubleValue();
            double a = ((Number) actual.field("v")).doubleValue();
            assertEquals(Double.doubleToLongBits(e), Double.doubleToLongBits(a), "value bits at " + i);
            assertEquals(expected.tags(), actual.tags());
        }
    }

    @Test
    void sparseFieldsAndAllTypesRoundTrip() {
        List<RawPoint> points = List.of(
                new RawPoint(1000, tags("host", "a", "zone", "z1"),
                        fields("d", 1.5, "l", 10L, "s", "ok", "b", true)),
                new RawPoint(2000, tags("host", "b"),
                        fields("d", -2.25, "l", -3L, "s", "err")),
                new RawPoint(3000, tags("host", "a"),
                        fields("l", Long.MAX_VALUE, "b", false)),
                new RawPoint(4000, tags(),
                        fields("d", 0.0, "s", "ok2")));
        Map<String, FieldType> schema = new LinkedHashMap<>();
        schema.put("b", FieldType.BOOLEAN);
        schema.put("d", FieldType.DOUBLE);
        schema.put("l", FieldType.LONG);
        schema.put("s", FieldType.STRING);
        byte[] bytes = SegmentCodec.encode("m", 1000L, points, schema);
        SegmentCodec.Decoded decoded = SegmentCodec.decode(bytes);
        assertEquals(4, decoded.points().size());
        assertEquals(1000L, decoded.minTimestamp());
        assertEquals(4000L, decoded.maxTimestamp());
        for (int i = 0; i < points.size(); i++) {
            RawPoint e = points.get(i);
            RawPoint a = decoded.points().get(i);
            assertEquals(e.timestamp(), a.timestamp());
            assertEquals(e.tags(), a.tags());
            assertEquals(e.fields(), a.fields());
        }
        assertEquals(schema, decoded.fieldTypes());
    }

    @Test
    void timestampDeltaOfDeltaHandlesNegativeAndIrregularValues() {
        List<RawPoint> points = List.of(
                new RawPoint(-5000, tags(), fields("v", 1.0)),
                new RawPoint(-5000, tags(), fields("v", 2.0)),
                new RawPoint(1_700_000_000_000L, tags(), fields("v", 3.0)),
                new RawPoint(1_700_000_000_001L, tags(), fields("v", 4.0)),
                new RawPoint(1_700_000_100_000L, tags(), fields("v", 5.0)));
        SegmentCodec.Decoded d = SegmentCodec.decode(SegmentCodec.encode("ts", 0, points, Map.of("v", FieldType.DOUBLE)));
        for (int i = 0; i < points.size(); i++) {
            assertEquals(points.get(i).timestamp(), d.points().get(i).timestamp());
        }
        // 乱序输入会被排序
        List<RawPoint> unsorted = List.of(points.get(4), points.get(0), points.get(2));
        SegmentCodec.Decoded d2 = SegmentCodec.decode(SegmentCodec.encode("ts", 0, unsorted, Map.of("v", FieldType.DOUBLE)));
        assertEquals(-5000, d2.points().get(0).timestamp());
        assertEquals(1_700_000_000_000L, d2.points().get(1).timestamp());
        assertEquals(1_700_000_100_000L, d2.points().get(2).timestamp());
    }

    @Test
    void gorillaDoublesCompressWellAndBooleansRoundTrip() {
        List<RawPoint> points = new ArrayList<>();
        Random random = new Random(7);
        boolean flag = true;
        for (int i = 0; i < 2000; i++) {
            double v = 100.0 + Math.sin(i / 50.0) * 0.5;
            if (i % 3 == 0) flag = !flag;
            points.add(new RawPoint(1_700_000_000_000L + i * 1000L, tags("host", "web-1", "env", "prod"),
                    fields("v", v, "flag", flag, "cnt", (long) i * 7L)));
        }
        byte[] bytes = SegmentCodec.encode("cpu", 1_700_000_000_000L, points, Map.of("v", FieldType.DOUBLE,
                "flag", FieldType.BOOLEAN, "cnt", FieldType.LONG));
        assertTrue(bytes.length < points.size() * 12, "列式段应明显压缩，实际 " + bytes.length + " 字节 / " + points.size() + " 点");
        SegmentCodec.Decoded d = SegmentCodec.decode(bytes);
        for (int i = 0; i < points.size(); i++) {
            assertEquals(points.get(i).fields(), d.points().get(i).fields(), "point " + i);
        }
    }

    @Test
    void emptySegmentAndCorruptionDetection() {
        byte[] empty = SegmentCodec.encode("m", 0, List.of(), Map.of());
        SegmentCodec.Decoded d = SegmentCodec.decode(empty);
        assertTrue(d.points().isEmpty());
        assertEquals("m", d.measurement());

        byte[] good = SegmentCodec.encode("m", 0, List.of(
                new RawPoint(1, tags("a", "1"), fields("v", 1.0)),
                new RawPoint(2, tags("a", "2"), fields("v", 2.0))), Map.of("v", FieldType.DOUBLE));
        byte[] flipped = Arrays.copyOf(good, good.length);
        flipped[flipped.length / 2] ^= 0x5A;
        assertThrows(ZTsdbException.class, () -> SegmentCodec.decode(flipped));
        assertThrows(ZTsdbException.class, () -> SegmentCodec.decode(new byte[]{1, 2, 3}));
        assertThrows(ZTsdbException.class, () -> SegmentCodec.decode(Arrays.copyOf(good, good.length - 3)));

        byte[] badMagic = Arrays.copyOf(good, good.length);
        badMagic[0] = 0;
        // 重新计算 CRC 后仍会因魔数报错
        java.util.zip.CRC32 crc = new java.util.zip.CRC32();
        crc.update(badMagic, 0, badMagic.length - 4);
        int v = (int) crc.getValue();
        badMagic[badMagic.length - 4] = (byte) (v >>> 24);
        badMagic[badMagic.length - 3] = (byte) (v >>> 16);
        badMagic[badMagic.length - 2] = (byte) (v >>> 8);
        badMagic[badMagic.length - 1] = (byte) v;
        assertThrows(ZTsdbException.class, () -> SegmentCodec.decode(badMagic));
    }
}
