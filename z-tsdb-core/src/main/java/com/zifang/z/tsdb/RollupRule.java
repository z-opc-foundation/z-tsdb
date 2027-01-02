package com.zifang.z.tsdb;

/**
 * 持久化降采样规则：把 source 的字段按固定时间桶聚合后写入 target（同标签集、时间戳=桶起点）。
 * watermark 为已处理到的桶边界（毫秒，开区间右端），随规则一起持久化到 rollups.json。
 */
public final class RollupRule {
    private final String id;
    private final String source;
    private final String target;
    private final String field;
    private final TsQuery.Agg agg;
    private final long intervalMillis;
    private final double quantile;
    private long watermark;

    public RollupRule(String id, String source, String target, String field, TsQuery.Agg agg, long intervalMillis,
                      double quantile, long watermark) {
        if (id == null || id.isBlank()) throw new ZTsdbException("rollup id 不能为空");
        if (source == null || source.isBlank()) throw new ZTsdbException("rollup source 不能为空");
        if (target == null || target.isBlank()) throw new ZTsdbException("rollup target 不能为空");
        if (field == null || field.isBlank()) throw new ZTsdbException("rollup field 不能为空");
        if (agg == null) throw new ZTsdbException("rollup agg 不能为空");
        if (intervalMillis <= 0) throw new ZTsdbException("rollup interval 必须大于 0");
        if (Double.isNaN(quantile) || quantile < 0 || quantile > 1) {
            throw new ZTsdbException("rollup quantile 必须在 [0,1]: " + quantile);
        }
        if (watermark < 0) throw new ZTsdbException("rollup watermark 不能为负");
        this.id = id;
        this.source = source;
        this.target = target;
        this.field = field;
        this.agg = agg;
        this.intervalMillis = intervalMillis;
        this.quantile = quantile;
        this.watermark = watermark;
    }

    public RollupRule(String id, String source, String field, TsQuery.Agg agg, long intervalMillis) {
        this(id, source, defaultTarget(source, intervalMillis), field, agg, intervalMillis, 0.5, 0L);
    }

    public static String defaultTarget(String source, long intervalMillis) {
        return source + "_rollup_" + intervalMillis + "ms";
    }

    public String id() {
        return id;
    }

    public String source() {
        return source;
    }

    public String target() {
        return target;
    }

    public String field() {
        return field;
    }

    public TsQuery.Agg agg() {
        return agg;
    }

    public long intervalMillis() {
        return intervalMillis;
    }

    public double quantile() {
        return quantile;
    }

    public long watermark() {
        return watermark;
    }

    void setWatermark(long watermark) {
        this.watermark = watermark;
    }

    @Override
    public String toString() {
        return "RollupRule{id=" + id + ", source=" + source + ", target=" + target + ", field=" + field
                + ", agg=" + agg + ", interval=" + intervalMillis + ", watermark=" + watermark + '}';
    }
}
