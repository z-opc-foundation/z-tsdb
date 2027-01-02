package com.zifang.z.tsdb.cluster;

import com.zifang.z.tsdb.ZTsdbException;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * 静态集群拓扑：成员节点 URL 列表、副本数、HTTP 超时。
 * 成员变更需人工同步修改所有节点配置，本实现不做成员发现 / 共识 / 自动重新分片。
 */
public final class ClusterConfig {
    private final List<String> members;
    private final int replicationFactor;
    private final long requestTimeoutMillis;

    private ClusterConfig(Builder b) {
        if (b.members.isEmpty()) throw new ZTsdbException("集群成员不能为空");
        this.members = Collections.unmodifiableList(new ArrayList<>(b.members));
        if (b.replicationFactor < 1 || b.replicationFactor > members.size()) {
            throw new ZTsdbException("replicationFactor 必须在 1.." + members.size() + " 之间: " + b.replicationFactor);
        }
        this.replicationFactor = b.replicationFactor;
        if (b.requestTimeoutMillis <= 0) throw new ZTsdbException("requestTimeoutMillis 必须大于 0");
        this.requestTimeoutMillis = b.requestTimeoutMillis;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static ClusterConfig of(String... members) {
        Builder b = builder();
        for (String m : members) b.member(m);
        return b.build();
    }

    public List<String> members() {
        return members;
    }

    public int replicationFactor() {
        return replicationFactor;
    }

    public long requestTimeoutMillis() {
        return requestTimeoutMillis;
    }

    static String normalize(String url) {
        if (url == null || url.isBlank()) throw new ZTsdbException("集群成员 URL 不能为空");
        String s = url.trim();
        while (s.endsWith("/")) s = s.substring(0, s.length() - 1);
        if (!s.startsWith("http://") && !s.startsWith("https://")) {
            throw new ZTsdbException("集群成员 URL 必须以 http:// 或 https:// 开头: " + url);
        }
        return s;
    }

    public static final class Builder {
        private final Set<String> members = new LinkedHashSet<>();
        private int replicationFactor = 2;
        private long requestTimeoutMillis = 3000;

        public Builder member(String url) {
            members.add(normalize(url));
            return this;
        }

        public Builder members(String... urls) {
            if (urls != null) {
                for (String u : urls) member(u);
            }
            return this;
        }

        public Builder replicationFactor(int factor) {
            this.replicationFactor = factor;
            return this;
        }

        public Builder requestTimeoutMillis(long millis) {
            this.requestTimeoutMillis = millis;
            return this;
        }

        public ClusterConfig build() {
            return new ClusterConfig(this);
        }
    }
}
