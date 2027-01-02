package com.zifang.z.tsdb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TsdbSnapshotTest {
    @Test
    void snapshotIsConsistentVerifiableAndIndependentlyOpenable(@TempDir Path tmp) throws Exception {
        Path dataDir = tmp.resolve("data");
        Path snapDir = tmp.resolve("snap");
        try (Tsdb db = Tsdb.open(TsdbOptions.builder(dataDir).partitionMillis(1000).build())) {
            db.write("cpu", 100, Map.of("host", "a"), Map.of("v", 1.0, "msg", "first event"));
            db.write("cpu", 1500, Map.of("host", "a"), Map.of("v", 2.0));
            db.write("cpu", 2600, Map.of("host", "b"), Map.of("v", 3.0));
            db.addRollup("r1", "cpu", "v", TsQuery.Agg.AVG, 1000);

            SnapshotInfo info = db.snapshot(snapDir);
            assertEquals(snapDir, info.dir());
            assertTrue(info.segmentCount() >= 2, "跨分区数据应有多个段: " + info.segmentCount());
            assertTrue(info.fileCount() >= 3, "manifest + segments + rollups");
            assertTrue(info.totalBytes() > 0);
            assertEquals(64, info.manifestSha256().length());
            assertTrue(Files.isRegularFile(snapDir.resolve("manifest.zts")));
            assertTrue(Files.isRegularFile(snapDir.resolve(SnapshotInfo.INFO_FILE)));
            assertTrue(Files.isRegularFile(snapDir.resolve("rollups.json")));
            assertFalse(Files.exists(snapDir.resolve("wal.log")), "快照不应包含 WAL");
            assertFalse(Files.exists(snapDir.resolve("LOCK")), "快照不应包含锁文件");

            // 校验通过
            SnapshotInfo verified = Tsdb.verifySnapshot(snapDir);
            assertEquals(info.segmentCount(), verified.segmentCount());
            assertEquals(info.manifestSha256(), verified.manifestSha256());
            assertEquals(info.totalBytes(), verified.totalBytes());

            // 快照目录可直接打开，数据与规则与快照时点一致
            try (Tsdb snapDb = Tsdb.open(snapDir)) {
                List<RawPoint> pts = snapDb.queryRaw("cpu", 0, 10_000, Map.of());
                assertEquals(3, pts.size());
                assertEquals(1.0, pts.get(0).field("v"));
                assertEquals(1, snapDb.search("cpu", "msg", "first").size());
                assertEquals(1, snapDb.rollupRules().size());
                assertEquals("r1", snapDb.rollupRules().get(0).id());
            }

            // 快照之后再写原库，不影响快照内容
            db.write("cpu", 3500, Map.of("host", "c"), Map.of("v", 4.0));
            try (Tsdb snapDb = Tsdb.open(snapDir)) {
                assertEquals(3, snapDb.queryRaw("cpu", 0, 10_000, Map.of()).size());
            }
        }
    }

    @Test
    void snapshotValidationAndTamperDetection(@TempDir Path tmp) throws Exception {
        Path dataDir = tmp.resolve("data");
        Path snapDir = tmp.resolve("snap");
        try (Tsdb db = Tsdb.open(dataDir)) {
            db.write("m", 1000, Map.of("k", "v"), Map.of("x", 1L));
            db.snapshot(snapDir);

            // 非空目录拒绝
            assertThrows(ZTsdbException.class, () -> db.snapshot(snapDir));

            // 内存库不支持快照
            try (Tsdb mem = Tsdb.inMemory()) {
                mem.write("m", 1, Map.of(), Map.of("x", 1L));
                assertThrows(ZTsdbException.class, () -> mem.snapshot(tmp.resolve("mem-snap")));
            }

            // 校验缺失元数据 / 篡改段文件
            Path empty = tmp.resolve("empty-snap");
            Files.createDirectories(empty);
            assertThrows(ZTsdbException.class, () -> Tsdb.verifySnapshot(empty));

            Path seg = null;
            try (var s = Files.list(snapDir.resolve("segments"))) {
                seg = s.findFirst().orElseThrow();
            }
            byte[] bytes = Files.readAllBytes(seg);
            bytes[bytes.length - 1] ^= 0x01;
            Files.write(seg, bytes, StandardOpenOption.TRUNCATE_EXISTING);
            Path finalSeg = seg;
            ZTsdbException ex = assertThrows(ZTsdbException.class, () -> Tsdb.verifySnapshot(snapDir));
            assertTrue(ex.getMessage().contains("校验和") || ex.getMessage().contains("不匹配"), ex.getMessage());

            // 目标路径是普通文件
            Path file = tmp.resolve("not-a-dir");
            Files.writeString(file, "x");
            assertThrows(ZTsdbException.class, () -> db.snapshot(file));
        }
    }
}
