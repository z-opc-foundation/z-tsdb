package com.zifang.z.tsdb;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 原始点查询构建器：时间范围 [from, to)、标签匹配、字段谓词、自定义谓词、排序与 limit/offset。
 */
public final class RawQuery {
    public enum Order { ASC, DESC }

    private final String measurement;
    private long from = Long.MIN_VALUE;
    private long to = Long.MAX_VALUE;
    private final Map<String, String> tagFilters = new LinkedHashMap<>();
    private final List<TagMatcher> tagMatchers = new ArrayList<>();
    private final List<FieldMatcher> fieldMatchers = new ArrayList<>();
    private final List<FullTextMatcher> textMatchers = new ArrayList<>();
    private java.util.function.Predicate<RawPoint> pointPredicate;
    private int limit;
    private int offset;
    private Order order = Order.ASC;

    private RawQuery(String measurement) {
        if (measurement == null || measurement.isBlank()) throw new ZTsdbException("measurement 不能为空");
        this.measurement = measurement;
    }

    public static RawQuery builder(String measurement) {
        return new RawQuery(measurement);
    }

    public RawQuery from(long from) {
        this.from = from;
        return this;
    }

    public RawQuery to(long to) {
        this.to = to;
        return this;
    }

    public RawQuery range(long from, long to) {
        this.from = from;
        this.to = to;
        return this;
    }

    public RawQuery tag(String key, String value) {
        if (key == null || key.isBlank()) throw new ZTsdbException("标签键不能为空");
        if (value == null) throw new ZTsdbException("标签值不能为 null: " + key);
        this.tagFilters.put(key, value);
        return this;
    }

    public RawQuery tags(Map<String, String> filters) {
        if (filters != null) {
            for (Map.Entry<String, String> e : filters.entrySet()) tag(e.getKey(), e.getValue());
        }
        return this;
    }

    public RawQuery where(TagMatcher... matchers) {
        if (matchers != null) {
            for (TagMatcher m : matchers) {
                if (m == null) throw new ZTsdbException("标签匹配器不能为 null");
                tagMatchers.add(m);
            }
        }
        return this;
    }

    public RawQuery filter(FieldMatcher... matchers) {
        if (matchers != null) {
            for (FieldMatcher m : matchers) {
                if (m == null) throw new ZTsdbException("字段谓词不能为 null");
                fieldMatchers.add(m);
            }
        }
        return this;
    }

    public RawQuery filter(String field, FieldMatcher.Op op, Object value) {
        fieldMatchers.add(FieldMatcher.of(field, op, value));
        return this;
    }

    /** 字符串字段全文匹配（词元 AND 语义，支持中英文）。 */
    public RawQuery match(String field, String query) {
        textMatchers.add(FullTextMatcher.of(field, query));
        return this;
    }

    public RawQuery match(FullTextMatcher matcher) {
        if (matcher == null) throw new ZTsdbException("全文匹配器不能为 null");
        textMatchers.add(matcher);
        return this;
    }

    public RawQuery wherePoint(java.util.function.Predicate<RawPoint> predicate) {
        this.pointPredicate = predicate;
        return this;
    }

    public RawQuery limit(int limit) {
        if (limit < 0) throw new ZTsdbException("limit 不能为负数");
        this.limit = limit;
        return this;
    }

    public RawQuery offset(int offset) {
        if (offset < 0) throw new ZTsdbException("offset 不能为负数");
        this.offset = offset;
        return this;
    }

    public RawQuery order(Order order) {
        if (order == null) throw new ZTsdbException("order 不能为空");
        this.order = order;
        return this;
    }

    public RawQuery descending() {
        this.order = Order.DESC;
        return this;
    }

    public RawQuery build() {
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
        return Collections.unmodifiableMap(tagFilters);
    }

    public List<TagMatcher> tagMatchers() {
        return Collections.unmodifiableList(tagMatchers);
    }

    public List<FieldMatcher> fieldMatchers() {
        return Collections.unmodifiableList(fieldMatchers);
    }

    public List<FullTextMatcher> textMatchers() {
        return Collections.unmodifiableList(textMatchers);
    }

    public java.util.function.Predicate<RawPoint> pointPredicate() {
        return pointPredicate;
    }

    public int limit() {
        return limit;
    }

    public int offset() {
        return offset;
    }

    public Order order() {
        return order;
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
