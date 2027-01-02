package com.zifang.z.tsdb.cluster;

import com.zifang.z.tsdb.RawPoint;
import com.zifang.z.tsdb.Tsdb;
import com.zifang.z.tsdb.TsdbHttpServer;
import com.zifang.z.tsdb.WritePoint;
import com.zifang.z.tsdb.ZTsdbException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterNodeTest {
    @Test
    void shardingReplicationFailoverAndWriteFailure(@TempDir Path tmp) {
        int n = 3;
        Tsdb[] dbs = new Tsdb[n];
        TsdbHttpServer[] servers = new TsdbHttpServer[n];
        String[] urls = new String[n];
        ClusterNode[] nodes = new ClusterNode[n];
        try {
            for (int i = 0; i < n; i++) {
                dbs[i] = Tsdb.open(tmp.resolve("node" + i));
                servers[i] = TsdbHttpServer.start(dbs[i], 0);
                urls[i] = "http://127.0.0.1:" + servers[i].port();
            }
            ClusterConfig config = ClusterConfig.builder().members(urls).replicationFactor(2)
                    .requestTimeoutMillis(1500).build();
            for (int i = 0; i < n; i++) {
                nodes[i] = new ClusterNode(dbs[i], servers[i], config, urls[i]);
                assertEquals(urls[i], nodes[i].selfUrl());
            }

            // 写入 30 个 measurement，每个通过不同入口节点写
            for (int i = 0; i < 30; i++) {
                String m = "metric_" + i;
                nodes[i % n].write(m, 1000 + i, Map.of("host", "h" + (i % 2)),
                        Map.of("value", (double) i));
            }
            Set<Integer> owningNodes = new HashSet<>();
            for (int i = 0; i < 30; i++) {
                String m = "metric_" + i;
                List<String> owners = nodes[0].owners(m);
                assertEquals(2, owners.size());
                assertEquals(owners, nodes[1].owners(m));
                List<String> sortedOwners = new ArrayList<>(owners);
                sortedOwners.sort(String::compareTo);
                for (int k = 0; k < n; k++) {
                    boolean isOwner = owners.contains(urls[k]);
                    if (isOwner) owningNodes.add(k);
                    List<RawPoint> local = dbs[k].queryRaw(m, Long.MIN_VALUE, Long.MAX_VALUE, Map.of());
                    assertEquals(isOwner ? 1 : 0, local.size(), "node " + k + " measurement " + m);
                }
                // 任意入口节点读取结果一致
                List<RawPoint> read = nodes[2].queryRaw(m, Long.MIN_VALUE, Long.MAX_VALUE, Map.of());
                assertEquals(1, read.size());
                assertEquals(1000 + i, read.get(0).timestamp());
            }
            assertEquals(3, owningNodes.size(), "分片应覆盖全部 3 个节点");

            // 批量跨 measurement 写入
            nodes[1].writeBatch(List.of(
                    new WritePoint("batch_a", 5000, Map.of("k", "1"), Map.of("v", 1.0)),
                    new WritePoint("batch_b", 6000, Map.of("k", "2"), Map.of("v", 2.0))));
            assertEquals(1, nodes[0].queryRaw("batch_a", 0, 10000).size());
            assertEquals(1, nodes[0].queryRaw("batch_b", 0, 10000).size());

            // 全文检索在集群读路径可用
            nodes[0].write("notes", 7000, Map.of("host", "x"), Map.of("msg", "disk failure on node"));
            List<RawPoint> found = nodes[1].search("notes", "msg", "disk failure");
            assertEquals(1, found.size());
            assertEquals(7000, found.get(0).timestamp());

            // 写失败副本：停掉某 measurement 的一个 owner 后，读应回退到另一个副本，写应报错
            String target = "metric_0";
            List<String> owners = nodes[0].owners(target);
            int failedIdx = indexOf(urls, owners.get(0));
            nodes[failedIdx].stopHttp();
            List<RawPoint> fallback = nodes[1].queryRaw(target, Long.MIN_VALUE, Long.MAX_VALUE, Map.of());
            assertEquals(1, fallback.size());
            assertEquals(1000, fallback.get(0).timestamp());

            int writer = (failedIdx + 1) % n;
            ZTsdbException ex = assertThrows(ZTsdbException.class,
                    () -> nodes[writer].write(target, 9999, Map.of("host", "h0"), Map.of("value", 99.0)));
            assertTrue(ex.getMessage().contains("失败副本"), ex.getMessage());
            assertTrue(ex.getMessage().contains(owners.get(0)), ex.getMessage());

            int observer = failedIdx == 0 ? 1 : 0;
            Map<String, Boolean> health = nodes[observer].health();
            assertEquals(Boolean.FALSE, health.get(owners.get(0)));
            assertEquals(Boolean.TRUE, health.get(urls[observer]));
            // 另一副本仍可读（即使该节点自身 HTTP 已停，其本地 db 数据仍在）
            List<RawPoint> localReplica = dbs[failedIdx].queryRaw(target, Long.MIN_VALUE, Long.MAX_VALUE, Map.of());
            assertEquals(1, localReplica.size());
        } finally {
            for (ClusterNode node : nodes) {
                if (node != null) {
                    try {
                        node.close();
                    } catch (RuntimeException ignored) {
                    }
                }
            }
        }
    }

    @Test
    void singleNodeAutoServerAndConfigValidation(@TempDir Path tmp) throws Exception {
        int port;
        try (ServerSocket ss = new ServerSocket(0)) {
            port = ss.getLocalPort();
        }
        String url = "http://127.0.0.1:" + port;
        ClusterConfig config = ClusterConfig.builder().members(url).replicationFactor(1).build();
        Tsdb db = Tsdb.inMemory();
        try (ClusterNode node = new ClusterNode(db, config, url)) {
            node.write("solo", 1234, Map.of("k", "v"), Map.of("x", 1L));
            List<RawPoint> pts = node.queryRaw("solo", 0, 2000);
            assertEquals(1, pts.size());
            assertEquals(1L, pts.get(0).field("x"));
            assertEquals(List.of(url), node.owners("solo"));
            assertEquals(Boolean.TRUE, node.health().get(url));

            assertThrows(ZTsdbException.class, () -> new ClusterNode(Tsdb.inMemory(), config,
                    "http://127.0.0.1:1"));
        }
        assertThrows(ZTsdbException.class, () -> ClusterConfig.builder().build());
        assertThrows(ZTsdbException.class, () -> ClusterConfig.builder().member("ftp://x").build());
        assertThrows(ZTsdbException.class, () -> ClusterConfig.builder().members("http://a:1", "http://b:2")
                .replicationFactor(3).build());
        assertThrows(ZTsdbException.class, () -> new ClusterConfig.Builder().build());
    }

    private static int indexOf(String[] arr, String value) {
        for (int i = 0; i < arr.length; i++) if (arr[i].equals(value)) return i;
        throw new IllegalStateException("not found: " + value);
    }
}
