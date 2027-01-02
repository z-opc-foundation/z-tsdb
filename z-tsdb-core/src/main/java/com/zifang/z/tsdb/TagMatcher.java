package com.zifang.z.tsdb;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * 标签匹配器：<code>=</code>、<code>!=</code>、<code>=~</code>、<code>!~</code>、<code>in</code>、
 * <code>exists</code>、<code>notExists</code>。
 *
 * <p>语义对齐 Prometheus label matcher：正则使用全串匹配（{@link java.util.regex.Matcher#matches()}）；
 * <code>!=</code> 与 <code>!~</code> 对缺失该标签的点同样成立；<code>=</code> / <code>=~</code> / <code>in</code> /
 * <code>exists</code> 要求标签存在。</p>
 */
public final class TagMatcher {
    public enum Op { EQ, NEQ, REGEX, NOT_REGEX, IN, EXISTS, NOT_EXISTS }

    private final String key;
    private final Op op;
    private final String value;
    private final Set<String> values;
    private final Pattern pattern;

    private TagMatcher(String key, Op op, String value, Set<String> values, Pattern pattern) {
        if (key == null || key.isBlank()) throw new ZTsdbException("标签匹配键不能为空");
        if (op == null) throw new ZTsdbException("标签匹配操作不能为空");
        this.key = key;
        this.op = op;
        this.value = value;
        this.values = values;
        this.pattern = pattern;
    }

    public static TagMatcher eq(String key, String value) {
        if (value == null) throw new ZTsdbException("标签匹配值不能为 null: " + key);
        return new TagMatcher(key, Op.EQ, value, null, null);
    }

    public static TagMatcher neq(String key, String value) {
        if (value == null) throw new ZTsdbException("标签匹配值不能为 null: " + key);
        return new TagMatcher(key, Op.NEQ, value, null, null);
    }

    public static TagMatcher regex(String key, String regex) {
        return new TagMatcher(key, Op.REGEX, regex, null, compile(regex));
    }

    public static TagMatcher notRegex(String key, String regex) {
        return new TagMatcher(key, Op.NOT_REGEX, regex, null, compile(regex));
    }

    public static TagMatcher in(String key, String... values) {
        if (values == null) throw new ZTsdbException("in 匹配值不能为 null");
        return in(key, Arrays.asList(values));
    }

    public static TagMatcher in(String key, Collection<String> values) {
        if (values == null || values.isEmpty()) throw new ZTsdbException("in 匹配值不能为空");
        Set<String> set = new LinkedHashSet<>();
        for (String v : values) {
            if (v == null) throw new ZTsdbException("in 匹配值不能为 null");
            set.add(v);
        }
        return new TagMatcher(key, Op.IN, null, Collections.unmodifiableSet(set), null);
    }

    public static TagMatcher exists(String key) {
        return new TagMatcher(key, Op.EXISTS, null, null, null);
    }

    public static TagMatcher notExists(String key) {
        return new TagMatcher(key, Op.NOT_EXISTS, null, null, null);
    }

    private static Pattern compile(String regex) {
        if (regex == null) throw new ZTsdbException("正则不能为 null");
        try {
            return Pattern.compile(regex);
        } catch (PatternSyntaxException e) {
            throw new ZTsdbException("非法正则: " + regex + " (" + e.getMessage() + ")", e);
        }
    }

    public String key() {
        return key;
    }

    public Op op() {
        return op;
    }

    public String value() {
        return value;
    }

    /** 是否可用于标签倒排索引做分区裁剪（仅等值匹配可以）。 */
    public boolean isEquality() {
        return op == Op.EQ;
    }

    public boolean matches(RawPoint point) {
        return matches(point.tags());
    }

    /**
     * 段级标签字典裁剪：给定某段内该标签出现过的全部值（null 或空表示段内没有该标签），
     * 判断该段是否仍可能存在匹配点。只有能证明“整段都不可能匹配”时才返回 false。
     */
    boolean mayMatchDictionary(java.util.List<String> presentValues) {
        boolean keyPresent = presentValues != null && !presentValues.isEmpty();
        switch (op) {
            case EQ:
                return keyPresent && presentValues.contains(value);
            case IN:
                if (!keyPresent) return false;
                for (String v : values) {
                    if (presentValues.contains(v)) return true;
                }
                return false;
            case REGEX:
                if (!keyPresent) return false;
                for (String v : presentValues) {
                    if (pattern.matcher(v).matches()) return true;
                }
                return false;
            case EXISTS:
                return keyPresent;
            case NEQ:
            case NOT_REGEX:
            case NOT_EXISTS:
            default:
                // 对缺失标签成立 / 否定语义无法只靠“出现过的值”排除整段
                return true;
        }
    }

    public boolean matches(Map<String, String> tags) {
        String v = tags.get(key);
        return switch (op) {
            case EQ -> v != null && v.equals(value);
            case NEQ -> v == null || !v.equals(value);
            case REGEX -> v != null && pattern.matcher(v).matches();
            case NOT_REGEX -> v == null || !pattern.matcher(v).matches();
            case IN -> v != null && values.contains(v);
            case EXISTS -> v != null;
            case NOT_EXISTS -> v == null;
        };
    }

    @Override
    public String toString() {
        return switch (op) {
            case EQ -> key + "=\"" + value + "\"";
            case NEQ -> key + "!=\"" + value + "\"";
            case REGEX -> key + "=~\"" + value + "\"";
            case NOT_REGEX -> key + "!~\"" + value + "\"";
            case IN -> key + " in " + values;
            case EXISTS -> key + " exists";
            case NOT_EXISTS -> key + " notExists";
        };
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof TagMatcher that)) return false;
        return op == that.op && key.equals(that.key) && Objects.equals(value, that.value)
                && Objects.equals(values, that.values);
    }

    @Override
    public int hashCode() {
        return Objects.hash(key, op, value, values);
    }
}
