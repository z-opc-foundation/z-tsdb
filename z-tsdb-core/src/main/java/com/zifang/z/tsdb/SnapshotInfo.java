package com.zifang.z.tsdb;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 数据目录一致性快照的元数据（写入快照目录下的 snapshot.json，供 verifySnapshot 校验）。
 */
public final class SnapshotInfo {
    public static final String INFO_FILE = "snapshot.json";
    public static final int FORMAT_VERSION = 1;

    public record FileEntry(String path, long size, String sha256) {
        public Map<String, Object> toMap() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("path", path);
            m.put("size", size);
            m.put("sha256", sha256);
            return m;
        }
    }

    private final Path dir;
    private final long createdAtMillis;
    private final int segmentCount;
    private final long totalBytes;
    private final String manifestSha256;
    private final List<FileEntry> files;

    SnapshotInfo(Path dir, long createdAtMillis, int segmentCount, long totalBytes, String manifestSha256,
                 List<FileEntry> files) {
        this.dir = dir;
        this.createdAtMillis = createdAtMillis;
        this.segmentCount = segmentCount;
        this.totalBytes = totalBytes;
        this.manifestSha256 = manifestSha256;
        this.files = Collections.unmodifiableList(new ArrayList<>(files));
    }

    public Path dir() {
        return dir;
    }

    public long createdAtMillis() {
        return createdAtMillis;
    }

    public int segmentCount() {
        return segmentCount;
    }

    public int fileCount() {
        return files.size();
    }

    public long totalBytes() {
        return totalBytes;
    }

    public String manifestSha256() {
        return manifestSha256;
    }

    public List<FileEntry> files() {
        return files;
    }

    public Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("dir", dir == null ? null : dir.toString());
        m.put("created_at", createdAtMillis);
        m.put("segment_count", segmentCount);
        m.put("file_count", files.size());
        m.put("total_bytes", totalBytes);
        m.put("manifest_sha256", manifestSha256);
        List<Map<String, Object>> fs = new ArrayList<>(files.size());
        for (FileEntry f : files) fs.add(f.toMap());
        m.put("files", fs);
        return m;
    }

    @Override
    public String toString() {
        return "SnapshotInfo{dir=" + dir + ", segments=" + segmentCount + ", files=" + files.size()
                + ", bytes=" + totalBytes + '}';
    }
}
