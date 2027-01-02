package com.zifang.z.tsdb;

import java.util.Objects;

/**
 * 字段谓词：在聚合 / 原始查询之前按字段值过滤点。
 *
 * <p>数值比较（GT/GTE/LT/LTE）要求字段值与比较值都是 {@link Number}；EQ/NEQ 对数值走 double 比较，
 * 其他类型走 equals。字段缺失的点对除 {@link Op#EXISTS} 之外的所有谓词都不成立。</p>
 */
public final class FieldMatcher {
    public enum Op { EQ, NEQ, GT, GTE, LT, LTE, EXISTS }

    private final String field;
    private final Op op;
    private final Object value;

    private FieldMatcher(String field, Op op, Object value) {
        if (field == null || field.isBlank()) throw new ZTsdbException("字段谓词的字段名不能为空");
        if (op == null) throw new ZTsdbException("字段谓词操作不能为空");
        if (op != Op.EXISTS && value == null) throw new ZTsdbException("字段谓词比较值不能为 null");
        if ((op == Op.GT || op == Op.GTE || op == Op.LT || op == Op.LTE) && !(value instanceof Number)) {
            throw new ZTsdbException("字段范围比较需要数值: " + field + " " + op + " " + value);
        }
        this.field = field;
        this.op = op;
        this.value = value;
    }

    public static FieldMatcher of(String field, Op op, Object value) {
        return new FieldMatcher(field, op, value);
    }

    public static FieldMatcher eq(String field, Object value) {
        return new FieldMatcher(field, Op.EQ, value);
    }

    public static FieldMatcher neq(String field, Object value) {
        return new FieldMatcher(field, Op.NEQ, value);
    }

    public static FieldMatcher gt(String field, double value) {
        return new FieldMatcher(field, Op.GT, value);
    }

    public static FieldMatcher gte(String field, double value) {
        return new FieldMatcher(field, Op.GTE, value);
    }

    public static FieldMatcher lt(String field, double value) {
        return new FieldMatcher(field, Op.LT, value);
    }

    public static FieldMatcher lte(String field, double value) {
        return new FieldMatcher(field, Op.LTE, value);
    }

    public static FieldMatcher exists(String field) {
        return new FieldMatcher(field, Op.EXISTS, null);
    }

    public String field() {
        return field;
    }

    public Op op() {
        return op;
    }

    public Object value() {
        return value;
    }

    public boolean matches(RawPoint point) {
        Object v = point.field(field);
        if (op == Op.EXISTS) return v != null;
        if (v == null) return false;
        return switch (op) {
            case EQ -> equalValues(v, value);
            case NEQ -> !equalValues(v, value);
            case GT -> compareNumeric(v, value) > 0;
            case GTE -> compareNumeric(v, value) >= 0;
            case LT -> compareNumeric(v, value) < 0;
            case LTE -> compareNumeric(v, value) <= 0;
            case EXISTS -> true;
        };
    }

    private static boolean equalValues(Object a, Object b) {
        if (a instanceof Number na && b instanceof Number nb) {
            return Double.compare(na.doubleValue(), nb.doubleValue()) == 0;
        }
        return Objects.equals(a, b);
    }

    private static int compareNumeric(Object a, Object b) {
        if (!(a instanceof Number na)) throw new ZTsdbException("字段不是数值类型，无法比较: " + a);
        double x = na.doubleValue();
        double y = ((Number) b).doubleValue();
        return Double.compare(x, y);
    }

    @Override
    public String toString() {
        return op == Op.EXISTS ? field + " exists" : field + " " + op + " " + value;
    }
}
