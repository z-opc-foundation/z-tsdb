package com.zifang.z.tsdb;

public enum FieldType {
    DOUBLE, LONG, STRING, BOOLEAN;

    public static FieldType infer(Object value) {
        if (value == null) throw new ZTsdbException("字段值不能为 null");
        if (value instanceof Double || value instanceof Float || value instanceof java.math.BigDecimal) return DOUBLE;
        if (value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte) return LONG;
        if (value instanceof String) return STRING;
        if (value instanceof Boolean) return BOOLEAN;
        throw new ZTsdbException("不支持的字段类型: " + value.getClass().getName());
    }

    public Object normalize(Object value) {
        if (value == null) throw new ZTsdbException("字段值不能为 null");
        return switch (this) {
            case DOUBLE -> {
                if (!(value instanceof Number n)) throw new ZTsdbException("字段需要 DOUBLE 值: " + value);
                yield n.doubleValue();
            }
            case LONG -> {
                if (!(value instanceof Number n)) throw new ZTsdbException("字段需要 LONG 值: " + value);
                yield n.longValue();
            }
            case STRING -> String.valueOf(value);
            case BOOLEAN -> {
                if (!(value instanceof Boolean b)) throw new ZTsdbException("字段需要 BOOLEAN 值: " + value);
                yield b;
            }
        };
    }

    public double toDouble(Object value) {
        if (value instanceof Number n) return n.doubleValue();
        throw new ZTsdbException("字段不是数值类型: " + value);
    }
}
