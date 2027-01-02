package com.zifang.z.tsdb;

/**
 * Tsdb 打开选项。
 *
 * <ul>
 *   <li><b>partitionMillis</b>：时间分区粒度，0 表示“沿用目录内既有配置，新目录默认 1 小时”。</li>
 *   <li><b>sync</b>：WAL / 段文件 / manifest 每次写入是否 fsync。</li>
 *   <li><b>exclusiveLock</b>：是否对数据目录加独占文件锁（默认开启，防止两个实例同时写同一目录）。</li>
 *   <li><b>maxMemoryPoints / maxWalBytes</b>：超过任一阈值（&gt; 0 时生效）自动 flush。</li>
 *   <li><b>retentionMillis</b>：保留期（&lt; 0 表示沿用目录内既有配置；0 表示不清理）。</li>
 *   <li><b>backgroundCompactionMillis</b>：后台维护周期（&gt; 0 开启，默认 0 关闭）。</li>
 *   <li><b>backgroundRollup</b>：后台维护时是否自动推进所有 rollup 规则（默认 false，需配合后台维护周期开启）。</li>
 *   <li><b>blockCacheBlocks</b>：v3 段块 LRU 缓存容量（默认 256 块；0 关闭缓存）。</li>
 * </ul>
 */
public final class TsdbOptions {
    private final java.nio.file.Path dir;
    private final boolean inMemory;
    private final long partitionMillis;
    private final boolean sync;
    private final boolean exclusiveLock;
    private final long maxMemoryPoints;
    private final long maxWalBytes;
    private final long retentionMillis;
    private final long backgroundCompactionMillis;
    private final boolean backgroundRollup;
    private final int blockCacheBlocks;

    private TsdbOptions(Builder b) {
        this.dir = b.dir;
        this.inMemory = b.inMemory;
        this.partitionMillis = b.partitionMillis;
        this.sync = b.sync;
        this.exclusiveLock = b.exclusiveLock;
        this.maxMemoryPoints = b.maxMemoryPoints;
        this.maxWalBytes = b.maxWalBytes;
        this.retentionMillis = b.retentionMillis;
        this.backgroundCompactionMillis = b.backgroundCompactionMillis;
        this.backgroundRollup = b.backgroundRollup;
        this.blockCacheBlocks = b.blockCacheBlocks;
        if (!inMemory && dir == null) throw new ZTsdbException("磁盘模式必须指定数据目录");
        if (partitionMillis < 0) throw new ZTsdbException("partitionMillis 不能为负数");
        if (maxMemoryPoints < 0) throw new ZTsdbException("maxMemoryPoints 不能为负数");
        if (maxWalBytes < 0) throw new ZTsdbException("maxWalBytes 不能为负数");
        if (retentionMillis < -1) throw new ZTsdbException("retentionMillis 不能小于 -1");
        if (backgroundCompactionMillis < 0) throw new ZTsdbException("backgroundCompactionMillis 不能为负数");
        if (blockCacheBlocks < 0) throw new ZTsdbException("blockCacheBlocks 不能为负数");
    }

    public static Builder builder(java.nio.file.Path dir) {
        if (dir == null) throw new ZTsdbException("数据目录不能为空");
        Builder b = new Builder();
        b.dir = dir;
        return b;
    }

    public static Builder inMemoryBuilder() {
        Builder b = new Builder();
        b.inMemory = true;
        b.exclusiveLock = false;
        return b;
    }

    public java.nio.file.Path dir() {
        return dir;
    }

    public boolean inMemory() {
        return inMemory;
    }

    public long partitionMillis() {
        return partitionMillis;
    }

    public boolean sync() {
        return sync;
    }

    public boolean exclusiveLock() {
        return exclusiveLock;
    }

    public long maxMemoryPoints() {
        return maxMemoryPoints;
    }

    public long maxWalBytes() {
        return maxWalBytes;
    }

    public long retentionMillis() {
        return retentionMillis;
    }

    public long backgroundCompactionMillis() {
        return backgroundCompactionMillis;
    }

    public boolean backgroundRollup() {
        return backgroundRollup;
    }

    public int blockCacheBlocks() {
        return blockCacheBlocks;
    }

    public static final class Builder {
        private java.nio.file.Path dir;
        private boolean inMemory;
        private long partitionMillis;
        private boolean sync;
        private boolean exclusiveLock = true;
        private long maxMemoryPoints;
        private long maxWalBytes;
        private long retentionMillis = -1;
        private long backgroundCompactionMillis;
        private boolean backgroundRollup;
        private int blockCacheBlocks = 256;

        private Builder() {
        }

        public Builder partitionMillis(long millis) {
            this.partitionMillis = millis;
            return this;
        }

        public Builder sync(boolean sync) {
            this.sync = sync;
            return this;
        }

        public Builder exclusiveLock(boolean exclusiveLock) {
            this.exclusiveLock = exclusiveLock;
            return this;
        }

        public Builder maxMemoryPoints(long maxMemoryPoints) {
            this.maxMemoryPoints = maxMemoryPoints;
            return this;
        }

        public Builder maxWalBytes(long maxWalBytes) {
            this.maxWalBytes = maxWalBytes;
            return this;
        }

        public Builder retentionMillis(long retentionMillis) {
            this.retentionMillis = retentionMillis;
            return this;
        }

        /** 后台维护线程周期（毫秒）：周期执行 flush 脏内存 + retention 清理；0 表示关闭（默认）。 */
        public Builder backgroundCompactionMillis(long millis) {
            this.backgroundCompactionMillis = millis;
            return this;
        }

        /** 后台维护线程每轮自动推进全部 rollup 规则（默认 false；需要同时开启 backgroundCompactionMillis）。 */
        public Builder backgroundRollup(boolean enabled) {
            this.backgroundRollup = enabled;
            return this;
        }

        /** 段块 LRU 缓存容量（块数，默认 256；0 表示不缓存，每次扫描重新读盘）。 */
        public Builder blockCacheBlocks(int blocks) {
            this.blockCacheBlocks = blocks;
            return this;
        }

        public TsdbOptions build() {
            return new TsdbOptions(this);
        }
    }
}
