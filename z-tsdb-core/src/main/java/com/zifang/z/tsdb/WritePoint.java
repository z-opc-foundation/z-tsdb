package com.zifang.z.tsdb;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

public final class WritePoint {
    private final String measurement;
    private final long timestamp;
    private final Map<String, String> tags;
    private final Map<String, Object> fields;

    public WritePoint(String measurement, long timestamp, Map<String, String> tags, Map<String, Object> fields) {
        if (measurement == null || measurement.isBlank()) throw new ZTsdbException("measurement 不能为空");
        if (fields == null || fields.isEmpty()) throw new ZTsdbException("写入点至少需要一个字段");
        this.measurement = measurement;
        this.timestamp = timestamp;
        Map<String, String> t = new LinkedHashMap<>();
        if (tags != null) {
            for (Map.Entry<String, String> e : tags.entrySet()) {
                if (e.getKey() == null || e.getValue() == null) throw new ZTsdbException("标签键值不能为 null");
                t.put(e.getKey(), e.getValue());
            }
        }
        this.tags = Collections.unmodifiableMap(t);
        this.fields = new LinkedHashMap<>(fields);
    }

    public String measurement() {
        return measurement;
    }

    public long timestamp() {
        return timestamp;
    }

    public Map<String, String> tags() {
        return tags;
    }

    public Map<String, Object> fields() {
        return fields;
    }
}
