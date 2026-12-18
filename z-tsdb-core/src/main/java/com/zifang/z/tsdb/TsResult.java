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

        public Bucket(long timestamp, double value, long count) {
            this.timestamp = timestamp;
            this.value = value;
            this.count = count;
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

        @Override
        public String toString() {
            return "Bucket{ts=" + timestamp + ", value=" + value + ", count=" + count + '}';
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
