package com.zifang.z.tsdb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class TsdbDurabilityV2Test {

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

    private static List<Long> timestamps(List<RawPoint> points) {
        return points.stream().map(RawPoint::timestamp).toList();
    }

    @Test
    void manifestOrphanCleanupAndUnknownSegment(@TempDir Path dir) throws IOException {
        try (Tsdb db = Tsdb.open(dir, 1000)) {
            db.write("m", 1000, tags("h", "a"), fields("v", 1.0));
            db.flush();
        }
        assertTrue(Files.exists(dir.resolve("manifest.zts")));
        Path segments = dir.resolve("segments");
        Path orphan = segments.resolve("seg-orphan-999.zts");
        Path tmp = segments.resolve("seg-orphan-1000.zts.tmp");
        Files.write(orphan, new byte[]{1, 2, 3, 4});
        Files.write(tmp, new byte[]{9});

        try (Tsdb db = Tsdb.open(dir)) {
            assertFalse(Files.exists(orphan), "不在 manifest 清单里的孤儿段应被清理");
            assertFalse(Files.exists(tmp), "残留临时文件应被清理");
            assertEquals(1, db.count("m", 0, 10_000, Map.of()));
        }
        Path bad = segments.resolve("bad.zts");
        Files.write(bad, new byte[]{1, 2, 3});
        assertThrows(ZTsdbException.class, () -> Tsdb.open(dir));
        Files.deleteIfExists(bad);

        // manifest 列出的段文件缺失 → 打开报错
        try (Stream<Path> s = Files.list(segments)) {
            for (Path p : s.toList()) Files.deleteIfExists(p);
        }
        assertThrows(ZTsdbException.class, () -> Tsdb.open(dir));
    }

    @Test
    void exclusiveLockPreventsTwoWriters(@TempDir Path dir) {
        try (Tsdb first = Tsdb.open(dir, 1000)) {
            first.write("m", 1000, tags("h", "a"), fields("v", 1.0));
            assertThrows(ZTsdbException.class, () -> Tsdb.open(dir, 1000));
            // 显式关闭独占锁时可在同目录打开第二个实例（能看到对方已写入 WAL 的数据）
            try (Tsdb second = Tsdb.open(TsdbOptions.builder(dir).partitionMillis(1000).exclusiveLock(false).build())) {
                assertEquals(1, second.count("m", 0, 10_000, Map.of()));
            }
        }
        // 关闭后锁释放，可重新打开
        try (Tsdb reopened = Tsdb.open(dir, 1000)) {
            assertEquals(1, reopened.count("m", 0, 10_000, Map.of()));
        }
    }

    @Test
    void partitionMillisCheckAndDefaultOpenUsesStoredConfig(@TempDir Path dir) {
        try (Tsdb db = Tsdb.open(dir, 1000)) {
            db.write("m", 500, tags(), fields("v", 1.0));
        }
        ZTsdbException mismatch = assertThrows(ZTsdbException.class, () -> Tsdb.open(dir, 2000));
        assertTrue(mismatch.getMessage().contains("partitionMillis"));
        try (Tsdb auto = Tsdb.open(dir)) {
            assertEquals(1000, auto.partitionMillis());
            assertEquals(1, auto.count("m", 0, 10_000, Map.of()));
        }
    }

    @Test
    void retentionPersistedAcrossReopen(@TempDir Path dir) {
        try (Tsdb db = Tsdb.open(dir, 1000)) {
            for (int i = 0; i < 5; i++) {
                db.write("temp", i * 1000L, tags("sensor", "s1"), fields("v", (double) i));
                db.write("other", i * 1000L, tags("sensor", "s2"), fields("v", (double) i * 2));
            }
            db.setRetention(2500);
        }
        try (Tsdb db = Tsdb.open(dir)) {
            assertEquals(2500, db.retentionMillis());
            db.applyRetention(5000);
            assertEquals(List.of(3000L, 4000L), timestamps(db.queryRaw("temp", 0, 10_000, Map.of())));
            assertEquals(List.of(3000L, 4000L), timestamps(db.queryRaw("other", 0, 10_000, Map.of())));
        }
        try (Tsdb db = Tsdb.open(dir)) {
            assertEquals(2500, db.retentionMillis());
            assertEquals(List.of(3000L, 4000L), timestamps(db.queryRaw("temp", 0, 10_000, Map.of())));
            assertEquals(2, db.count("other", 0, 10_000, Map.of()));
        }
    }

    @Test
    void crashAfterManifestCommitBeforeWalTruncateDoesNotDuplicate(@TempDir Path dir) throws Exception {
        try (Tsdb db = Tsdb.open(dir, 1000)) {
            for (int i = 0; i < 3; i++) db.write("m", i * 1000L, tags("h", "a"), fields("v", (double) i));
            db.flush();
        }
        // 模拟：新段已落盘、manifest 已提交 walOffset=N，但 WAL 还没来得及截断（仍是 N 字节）
        TsStorage st = new TsStorage(dir, false, false, false);
        TsStorage.ManifestData mf = st.readManifest();
        long bytes = st.appendWal(List.of(
                new TsStorage.Entry("m", new RawPoint(0, tags("h", "a"), fields("v", 0.0))),
                new TsStorage.Entry("m", new RawPoint(1000, tags("h", "a"), fields("v", 1.0))),
                new TsStorage.Entry("m", new RawPoint(2000, tags("h", "a"), fields("v", 2.0)))));
        assertTrue(bytes > 0);
        long walSize = st.walSize();
        st.writeManifest(mf.withWalOffset(walSize));
        st.close();

        try (Tsdb db = Tsdb.open(dir, 1000)) {
            assertEquals(3, db.count("m", 0, 10_000, Map.of()), "已提交进段的 WAL 字节不得重放成重复点");
            assertEquals(3, db.queryRaw("m", 0, 10_000, Map.of()).size());
        }

        // 模拟：WAL 已截断为 0，但 manifest 还记着旧 walOffset=N（截断后、manifest 复位前崩溃）
        TsStorage st2 = new TsStorage(dir, false, false, false);
        st2.truncateWal();
        st2.close();
        try (Tsdb db = Tsdb.open(dir, 1000)) {
            assertEquals(3, db.count("m", 0, 10_000, Map.of()));
            db.write("m", 5000, tags("h", "a"), fields("v", 9.0));
        }
        TsStorage st3 = new TsStorage(dir, false, false, false);
        assertEquals(0L, st3.readManifest().walOffset(), "打开时应自动复位过期 walOffset");
        st3.close();
        try (Tsdb db = Tsdb.open(dir, 1000)) {
            assertEquals(4, db.count("m", 0, 10_000, Map.of()));
            assertEquals(List.of(0L, 1000L, 2000L, 5000L), timestamps(db.queryRaw("m", 0, 10_000, Map.of())));
        }
    }

    @Test
    void autoFlushByMemoryPointsAndWalBytes(@TempDir Path dir) {
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(dir).partitionMillis(1000).maxMemoryPoints(3).build())) {
            for (int i = 0; i < 4; i++) {
                db.write("m", i * 1000L, tags("h", "a"), fields("v", (double) i));
            }
            Map<String, Object> snap = db.metricsSnapshot();
            assertTrue(((Number) snap.get("auto_flushes_total")).longValue() >= 1);
            assertEquals(1L, snap.get("memory_points"));
            assertTrue(((Number) snap.get("segments")).longValue() >= 3);
        }
        try (Tsdb db = Tsdb.open(dir, 1000)) {
            assertEquals(4, db.count("m", 0, 10_000, Map.of()));
        }

        Path dir2 = dir.resolveSibling(dir.getFileName() + "-wal");
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(dir2).partitionMillis(1000).maxWalBytes(1).build())) {
            db.write("m", 0, tags("h", "a"), fields("v", 1.0));
            Map<String, Object> snap = db.metricsSnapshot();
            assertTrue(((Number) snap.get("auto_flushes_total")).longValue() >= 1);
            assertEquals(0L, snap.get("memory_points"));
            assertEquals(0L, snap.get("wal_file_bytes"));
        }
        try (Tsdb db = Tsdb.open(dir2, 1000)) {
            assertEquals(1, db.count("m", 0, 10_000, Map.of()));
        }
    }

    @Test
    void dedupeAcrossCrashReplayFromWal(@TempDir Path dir) {
        TsdbOptions opts = TsdbOptions.builder(dir).partitionMillis(1000).exclusiveLock(false).build();
        Tsdb crashed = Tsdb.open(opts);
        crashed.write("m", 1000, tags("h", "a"), fields("v", 1.0));
        crashed.write("m", 1000, tags("h", "a"), fields("v", 2.0));
        assertEquals(1, crashed.count("m", 0, 10_000, Map.of()));
        // 模拟进程未 close 即崩溃，另一个实例接管目录重放 WAL：两条同 (序列, 时间戳) 只留最后一条
        try (Tsdb recovered = Tsdb.open(opts)) {
            List<RawPoint> pts = recovered.queryRaw("m", 0, 10_000, Map.of());
            assertEquals(1, pts.size());
            assertEquals(2.0, ((Number) pts.get(0).field("v")).doubleValue(), 1e-9);
        }
    }

    @Test
    void corruptManifestFailsFast(@TempDir Path dir) throws IOException {
        try (Tsdb db = Tsdb.open(dir, 1000)) {
            db.write("m", 1000, tags(), fields("v", 1.0));
        }
        Path manifest = dir.resolve("manifest.zts");
        byte[] bytes = Files.readAllBytes(manifest);
        bytes[bytes.length / 2] ^= 0x7F;
        Files.write(manifest, bytes);
        assertThrows(ZTsdbException.class, () -> Tsdb.open(dir, 1000));
    }

    @Test
    void legacyV1DirectoryMigratesToManifest(@TempDir Path dir) throws IOException {
        Files.createDirectories(dir.resolve("segments"));
        List<RawPoint> segPoints = List.of(
                new RawPoint(100, tags("host", "h1"), fields("v", 1.5)),
                new RawPoint(200, tags("host", "h1"), fields("v", 2.5)));
        Path seg = dir.resolve("segments").resolve("seg-legacy-1.zts");
        Files.write(seg, LegacyV1Writer.encode("old", 0L, segPoints, Map.of("v", FieldType.DOUBLE)));

        TsStorage st = new TsStorage(dir, false, false, false);
        st.appendWal(List.of(new TsStorage.Entry("old", new RawPoint(300, tags("host", "h2"), fields("v", 3.5)))));
        st.close();
        assertFalse(Files.exists(dir.resolve("manifest.zts")));

        try (Tsdb db = Tsdb.open(dir)) {
            assertEquals(3, db.count("old", 0, 10_000, Map.of()));
            assertEquals(FieldType.DOUBLE, db.schema("old").fieldType("v"));
            assertEquals(3.5, ((Number) db.latest("old", Map.of()).orElseThrow().field("v")).doubleValue(), 1e-9);
            assertEquals(2, db.seriesCount("old"));
            assertTrue(Files.exists(dir.resolve("manifest.zts")), "旧目录打开后应补写 manifest");
        }
        try (Tsdb db = Tsdb.open(dir, 3_600_000L)) {
            assertEquals(3, db.count("old", 0, 10_000, Map.of()));
            assertEquals(1.5, ((Number) db.queryRaw("old", 100, 200, Map.of()).get(0).field("v")).doubleValue(), 1e-9);
        }
    }

    @Test
    void deleteSeriesIsDurableAfterReopen(@TempDir Path dir) {
        try (Tsdb db = Tsdb.open(dir, 1000)) {
            for (int i = 0; i < 2; i++) {
                db.write("cpu", i * 1000L, tags("host", "a"), fields("v", 1.0));
                db.write("cpu", i * 1000L, tags("host", "b"), fields("v", 2.0));
            }
            db.flush();
            db.write("cpu", 5000, tags("host", "a"), fields("v", 3.0)); // 删除时 WAL 里还有 host=a 的待落盘点
            db.deleteSeries("cpu", tags("host", "a"));
            assertEquals(2, db.count("cpu", 0, 10_000, Map.of("host", "b")));
            assertEquals(0, db.count("cpu", 0, 10_000, Map.of("host", "a")));
        }
        try (Tsdb db = Tsdb.open(dir)) {
            assertEquals(List.of("b"), new java.util.ArrayList<>(db.tagValues("cpu", "host")));
            assertEquals(2, db.count("cpu", 0, 10_000, Map.of()));
            assertTrue(db.queryRaw("cpu", 0, 10_000, Map.of("host", "a")).isEmpty());
        }
    }
}
