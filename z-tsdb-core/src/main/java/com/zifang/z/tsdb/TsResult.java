package com.zifang.z.tsdb;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class TsResult {
    public static final class Bucket {
        private final long timestamp;
        private final double value;
        private final long count;
        private final boolean nullValue;

        public Bucket(long timestamp, double value, long count) {
            this(timestamp, value, count, false);
        }

        public Bucket(long timestamp, double value, long count, boolean nullValue) {
            this.timestamp = timestamp;
            this.value = value;
            this.count = count;
            this.nullValue = nullValue;
        }

        public long timestamp() {
            return timestamp;
        }

        public double value() {
            return value;
        }

        public long count() {
            return count;
        }

        /** 是否为空桶占位（fill = NULL / PREVIOUS 缺失前值 / LINEAR 两端缺失）。 */
        public boolean isNull() {
            return nullValue;
        }

        @Override
        public String toString() {
            return "Bucket{ts=" + timestamp + ", value=" + (nullValue ? "null" : value) + ", count=" + count + '}';
        }
    }

    public static final class Series {
        private final Map<String, String> tags;
        private final List<Bucket> buckets;

        public Series(Map<String, String> tags, List<Bucket> buckets) {
            this.tags = Collections.unmodifiableMap(new LinkedHashMap<>(tags));
            this.buckets = Collections.unmodifiableList(new ArrayList<>(buckets));
        }

        public Map<String, String> tags() {
            return tags;
        }

        public List<Bucket> buckets() {
            return buckets;
        }

        @Override
        public String toString() {
            return "Series{tags=" + tags + ", buckets=" + buckets + '}';
        }
    }

    private final List<Series> series;

    public TsResult(List<Series> series) {
        this.series = Collections.unmodifiableList(new ArrayList<>(series));
    }

    public List<Series> series() {
        return series;
    }

    public boolean isEmpty() {
        return series.isEmpty();
    }

    @Override
    public String toString() {
        return "TsResult{series=" + series + '}';
    }
}
