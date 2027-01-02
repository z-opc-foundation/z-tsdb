package com.zifang.z.tsdb;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * SQL 查询结果：列名 + 行（按列顺序的值列表）。原始点查询固定含 time 列（毫秒时间戳）。
 */
public final class SqlResult {
    private final List<String> columns;
    private final List<List<Object>> rows;
    private final long scannedPoints;

    public SqlResult(List<String> columns, List<List<Object>> rows) {
        this(columns, rows, 0);
    }

    SqlResult(List<String> columns, List<List<Object>> rows, long scannedPoints) {
        this.columns = Collections.unmodifiableList(new ArrayList<>(columns));
        List<List<Object>> copy = new ArrayList<>(rows.size());
        for (List<Object> row : rows) copy.add(Collections.unmodifiableList(new ArrayList<>(row)));
        this.rows = Collections.unmodifiableList(copy);
        this.scannedPoints = scannedPoints;
    }

    public List<String> columns() {
        return columns;
    }

    public List<List<Object>> rows() {
        return rows;
    }

    public int rowCount() {
        return rows.size();
    }

    public boolean isEmpty() {
        return rows.isEmpty();
    }

    public long scannedPoints() {
        return scannedPoints;
    }

    /** 按列名映射成 Map 的行视图（便于 JSON / 调用方按名取值）。 */
    public List<Map<String, Object>> rowMaps() {
        List<Map<String, Object>> out = new ArrayList<>(rows.size());
        for (List<Object> row : rows) {
            Map<String, Object> m = new LinkedHashMap<>();
            for (int i = 0; i < columns.size(); i++) {
                m.put(columns.get(i), i < row.size() ? row.get(i) : null);
            }
            out.add(m);
        }
        return out;
    }

    public Map<String, Object> toJsonMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("columns", columns);
        m.put("rows", rows);
        m.put("row_count", rows.size());
        return m;
    }

    @Override
    public String toString() {
        return "SqlResult{columns=" + columns + ", rows=" + rows + '}';
    }
}
