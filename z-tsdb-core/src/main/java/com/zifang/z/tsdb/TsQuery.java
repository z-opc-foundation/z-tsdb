package com.zifang.z.tsdb;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 降采样/聚合查询构建器。from 闭区间，to 开区间。
 */
public final class TsQuery {
    public enum Agg {
        AVG, SUM, MIN, MAX, COUNT, FIRST, LAST,
        /** 桶内极差 max - min。 */
        RANGE,
        /** 桶内中位数。 */
        MEDIAN,
        /** 桶内总体标准差（除以 n）。 */
        STDDEV,
        /** 桶内分位数，配合 {@link TsQuery#quantile(double)} 使用。 */
        QUANTILE,
        /** 计数器增量：处理归零重置后的总增量（不除时间）。 */
        INCREASE,
        /** 计数器每秒增量：INCREASE / 桶内时间跨度（秒）。 */
        RATE,
        /** 变化率：每秒差分 (last - first) / 秒数，不做计数器重置处理。 */
        DERIVATIVE
    }

    private final String measurement;
    private long from = Long.MIN_VALUE;
    private long to = Long.MAX_VALUE;
    private final Map<String, String> tagFilters = new LinkedHashMap<>();
    private final List<TagMatcher> tagMatchers = new ArrayList<>();
    private final List<FieldMatcher> fieldMatchers = new ArrayList<>();
    private final List<FullTextMatcher> textMatchers = new ArrayList<>();
    private final List<String> groupBy = new ArrayList<>();
    private String field;
    private long intervalMillis;
    private long timeOffsetMillis;
    private Agg agg = Agg.AVG;
    private double quantile = 0.5;
    private Fill fill = Fill.NONE;
    private int limit;
    private int skip;

    private TsQuery(String measurement) {
        if (measurement == null || measurement.isBlank()) throw new ZTsdbException("measurement 不能为空");
        this.measurement = measurement;
    }

    public static TsQuery builder(String measurement) {
        return new TsQuery(measurement);
    }

    public TsQuery from(long from) {
        this.from = from;
        return this;
    }

    public TsQuery to(long to) {
        this.to = to;
        return this;
    }

    public TsQuery range(long from, long to) {
        this.from = from;
        this.to = to;
        return this;
    }

    public TsQuery tag(String key, String value) {
        if (key == null || key.isBlank()) throw new ZTsdbException("标签键不能为空");
        if (value == null) throw new ZTsdbException("标签值不能为 null: " + key);
        this.tagFilters.put(key, value);
        return this;
    }

    public TsQuery tags(Map<String, String> filters) {
        if (filters != null) {
            for (Map.Entry<String, String> e : filters.entrySet()) tag(e.getKey(), e.getValue());
        }
        return this;
    }

    public TsQuery where(TagMatcher... matchers) {
        if (matchers != null) {
            for (TagMatcher m : matchers) {
                if (m == null) throw new ZTsdbException("标签匹配器不能为 null");
                tagMatchers.add(m);
            }
        }
        return this;
    }

    public TsQuery filter(FieldMatcher... matchers) {
        if (matchers != null) {
            for (FieldMatcher m : matchers) {
                if (m == null) throw new ZTsdbException("字段谓词不能为 null");
                fieldMatchers.add(m);
            }
        }
        return this;
    }

    public TsQuery filter(String field, FieldMatcher.Op op, Object value) {
        fieldMatchers.add(FieldMatcher.of(field, op, value));
        return this;
    }

    /** 字符串字段全文匹配（词元 AND 语义），在聚合前过滤点。 */
    public TsQuery match(String field, String query) {
        textMatchers.add(FullTextMatcher.of(field, query));
        return this;
    }

    public TsQuery groupBy(String... tagKeys) {
        for (String k : tagKeys) if (!groupBy.contains(k)) groupBy.add(k);
        return this;
    }

    public TsQuery field(String field) {
        this.field = field;
        return this;
    }

    public TsQuery interval(long millis) {
        if (millis <= 0) throw new ZTsdbException("interval 必须大于 0");
        this.intervalMillis = millis;
        return this;
    }

    /** 时间桶对齐偏移（毫秒）：bucketStart = floorDiv(ts - offset, interval) * interval + offset。 */
    public TsQuery timeOffset(long millis) {
        this.timeOffsetMillis = millis;
        return this;
    }

    public TsQuery agg(Agg agg) {
        if (agg == null) throw new ZTsdbException("agg 不能为空");
        this.agg = agg;
        return this;
    }

    public TsQuery quantile(double q) {
        if (Double.isNaN(q) || q < 0.0 || q > 1.0) throw new ZTsdbException("分位数必须在 [0, 1] 内: " + q);
        this.quantile = q;
        this.agg = Agg.QUANTILE;
        return this;
    }

    public TsQuery fill(Fill fill) {
        if (fill == null) throw new ZTsdbException("fill 不能为空");
        this.fill = fill;
        return this;
    }

    public TsQuery limit(int limit) {
        if (limit < 0) throw new ZTsdbException("limit 不能为负数");
        this.limit = limit;
        return this;
    }

    /** 跳过每个序列开头的 N 个桶（在 fill 之后、limit 之前生效）。 */
    public TsQuery skip(int skip) {
        if (skip < 0) throw new ZTsdbException("skip 不能为负数");
        this.skip = skip;
        return this;
    }

    public String measurement() {
        return measurement;
    }

    public long from() {
        return from;
    }

    public long to() {
        return to;
    }

    public Map<String, String> tagFilters() {
        return tagFilters;
    }

    public List<TagMatcher> tagMatchers() {
        return tagMatchers;
    }

    public List<FieldMatcher> fieldMatchers() {
        return fieldMatchers;
    }

    public List<String> groupBy() {
        return groupBy;
    }

    public List<FullTextMatcher> textMatchers() {
        return textMatchers;
    }

    public String field() {
        return field;
    }

    public long intervalMillis() {
        return intervalMillis;
    }

    public long timeOffsetMillis() {
        return timeOffsetMillis;
    }

    public Agg agg() {
        return agg;
    }

    public double quantile() {
        return quantile;
    }

    public Fill fill() {
        return fill;
    }

    public int limit() {
        return limit;
    }

    public int skip() {
        return skip;
    }

    /** 合并 Map 等值过滤与显式匹配器。 */
    List<TagMatcher> allTagMatchers() {
        List<TagMatcher> all = new ArrayList<>(tagFilters.size() + tagMatchers.size());
        for (Map.Entry<String, String> e : tagFilters.entrySet()) {
            all.add(TagMatcher.eq(e.getKey(), e.getValue()));
        }
        all.addAll(tagMatchers);
        return all;
    }
}
