package com.zifang.z.tsdb;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 降采样/聚合查询构建器。from 闭区间，to 开区间。
 */
public final class TsQuery {
    public enum Agg { AVG, SUM, MIN, MAX, COUNT, FIRST, LAST }

    private final String measurement;
    private long from = Long.MIN_VALUE;
    private long to = Long.MAX_VALUE;
    private final Map<String, String> tagFilters = new LinkedHashMap<>();
    private final List<String> groupBy = new ArrayList<>();
    private String field;
    private long intervalMillis;
    private Agg agg = Agg.AVG;
    private int limit;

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
        this.tagFilters.put(key, value);
        return this;
    }

    public TsQuery tags(Map<String, String> filters) {
        if (filters != null) this.tagFilters.putAll(filters);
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

    public TsQuery agg(Agg agg) {
        if (agg == null) throw new ZTsdbException("agg 不能为空");
        this.agg = agg;
        return this;
    }

    public TsQuery limit(int limit) {
        this.limit = limit;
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

    public List<String> groupBy() {
        return groupBy;
    }

    public String field() {
        return field;
    }

    public long intervalMillis() {
        return intervalMillis;
    }

    public Agg agg() {
        return agg;
    }

    public int limit() {
        return limit;
    }
}
