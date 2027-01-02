package com.zifang.z.tsdb;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class RawPoint {
    private final long timestamp;
    private final Map<String, String> tags;
    private final Map<String, Object> fields;
    private volatile String seriesKey;

    public RawPoint(long timestamp, Map<String, String> tags, Map<String, Object> fields) {
        if (fields == null || fields.isEmpty()) throw new ZTsdbException("写入点至少需要一个字段");
        this.timestamp = timestamp;
        Map<String, String> t = new LinkedHashMap<>();
        if (tags != null) {
            for (Map.Entry<String, String> e : tags.entrySet()) {
                if (e.getKey() == null || e.getValue() == null) throw new ZTsdbException("标签键值不能为 null");
                t.put(e.getKey(), e.getValue());
            }
        }
        this.tags = Collections.unmodifiableMap(t);
        Map<String, Object> f = new LinkedHashMap<>();
        for (Map.Entry<String, Object> e : fields.entrySet()) {
            if (e.getKey() == null) throw new ZTsdbException("字段名不能为 null");
            if (e.getValue() == null) throw new ZTsdbException("字段值不能为 null: " + e.getKey());
            f.put(e.getKey(), e.getValue());
        }
        this.fields = Collections.unmodifiableMap(f);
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

    public Object field(String name) {
        return fields.get(name);
    }

    /**
     * 序列键：与标签插入顺序无关的规范化字符串（按标签键排序后拼接）。
     * 同一 measurement 下，seriesKey 相同即同一条时间线。
     */
    public String seriesKey() {
        String k = seriesKey;
        if (k == null) {
            if (tags.isEmpty()) {
                k = "";
            } else {
                List<String> keys = new ArrayList<>(tags.keySet());
                Collections.sort(keys);
                StringBuilder sb = new StringBuilder();
                for (String key : keys) {
                    sb.append(key).append('\u0001').append(tags.get(key)).append('\u0002');
                }
                k = sb.toString();
            }
            seriesKey = k;
        }
        return k;
    }

    @Override
    public String toString() {
        return "RawPoint{ts=" + timestamp + ", tags=" + tags + ", fields=" + fields + '}';
    }
}
