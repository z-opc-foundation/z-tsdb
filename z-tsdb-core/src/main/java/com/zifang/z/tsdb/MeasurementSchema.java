package com.zifang.z.tsdb;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

public final class MeasurementSchema {
    private final String name;
    private final Map<String, FieldType> fields = new LinkedHashMap<>();

    public MeasurementSchema(String name) {
        if (name == null || name.isBlank()) throw new ZTsdbException("measurement 不能为空");
        this.name = name;
    }

    public String name() {
        return name;
    }

    public Map<String, FieldType> fields() {
        return Collections.unmodifiableMap(fields);
    }

    public Set<String> fieldNames() {
        return fields.keySet();
    }

    public FieldType fieldType(String field) {
        return fields.get(field);
    }

    public void registerField(String field, FieldType type) {
        FieldType existing = fields.get(field);
        if (existing == null) {
            fields.put(field, type);
        } else if (existing != type) {
            throw new ZTsdbException("字段类型冲突: " + name + "." + field + " 已为 " + existing + "，写入 " + type);
        }
    }
}
