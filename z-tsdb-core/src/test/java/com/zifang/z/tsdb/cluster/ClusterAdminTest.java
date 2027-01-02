package com.zifang.z.tsdb.cluster;

import com.zifang.z.tsdb.RawPoint;
import com.zifang.z.tsdb.Tsdb;
import com.zifang.z.tsdb.TsdbHttpServer;
import com.zifang.z.tsdb.TsdbOptions;
import com.zifang.z.tsdb.ZTsdbException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterAdminTest {
    @Test
    void deleteAndCompactBroadcastToAllOwners(@TempDir Path tmp) {
        int n = 3;
        Tsdb[] dbs = new Tsdb[n];
        TsdbHttpServer[] servers = new TsdbHttpServer[n];
        String[] urls = new String[n];
        ClusterNode[] nodes = new ClusterNode[n];
        try {
            for (int i = 0; i < n; i++) {
                dbs[i] = Tsdb.open(TsdbOptions.builder(tmp.resolve("node" + i)).partitionMillis(1000).build());
                servers[i] = TsdbHttpServer.start(dbs[i], 0);
                urls[i] = "http://127.0.0.1:" + servers[i].port();
            }
            ClusterConfig config = ClusterConfig.builder().members(urls).replicationFactor(2)
                    .requestTimeoutMillis(1500).build();
            for (int i = 0; i < n; i++) {
                nodes[i] = new ClusterNode(dbs[i], servers[i], config, urls[i]);
            }

            // 4 个点跨 2 个分区，同步写到 2 个 owner
            nodes[0].write("cpu", 100, Map.of("host", "a"), Map.of("v", 1.0));
            nodes[0].write("cpu", 1500, Map.of("host", "a"), Map.of("v", 2.0));
            nodes[0].write("cpu", 2600, Map.of("host", "b"), Map.of("v", 3.0));
            nodes[0].write("cpu", 3700, Map.of("host", "b"), Map.of("v", 4.0));
            List<String> owners = nodes[0].owners("cpu");
            assertEquals(2, owners.size());

            // 所有 owner 都先 flush 成多个分区段，再由集群 compact 合并为跨分区段
            for (String o : owners) {
                dbs[indexOf(urls, o)].flush();
            }
            int merged = nodes[2].compactRange("cpu", 0, 10_000);
            assertEquals(8, merged, "2 个 owner 各合并 4 点");
            // 再合并应为 0：每个 owner 只剩一个跨分区段
            assertEquals(0, nodes[1].compactRange("cpu", 0, 10_000));
            List<RawPoint> pts = nodes[1].queryRaw("cpu", 0, 10_000);
            assertEquals(4, pts.size());
            assertEquals(100L, pts.get(0).timestamp());
            assertEquals(3700L, pts.get(3).timestamp());

            // deleteRange 广播：删除 [0, 2000) → 每个 owner 只剩 2 点
            nodes[1].deleteRange("cpu", 0, 2000);
            assertEquals(2, nodes[0].queryRaw("cpu", 0, 10_000).size());
            for (String o : owners) {
                assertEquals(2, dbs[indexOf(urls, o)].queryRaw("cpu", 0, 10_000, Map.of()).size());
            }

            // deleteSeries 广播：此时只剩 host=b 的两个点
            nodes[2].deleteSeries("cpu", Map.of("host", "b"));
            assertTrue(nodes[0].queryRaw("cpu", 0, 10_000).isEmpty());

            // 再写一个点后通过 deleteMeasurement 广播全删
            nodes[0].write("cpu", 4100, Map.of("host", "c"), Map.of("v", 9.0));
            assertEquals(1, nodes[0].queryRaw("cpu", 0, 10_000).size());
            nodes[0].deleteMeasurement("cpu");
            assertTrue(nodes[1].queryRaw("cpu", 0, 10_000).isEmpty());
            for (String o : owners) {
                assertTrue(dbs[indexOf(urls, o)].queryRaw("cpu", Long.MIN_VALUE, Long.MAX_VALUE, Map.of()).isEmpty());
            }

            // 参数校验
            assertThrows(ZTsdbException.class, () -> nodes[0].deleteRange("cpu", 5, 5));
            assertThrows(ZTsdbException.class, () -> nodes[0].deleteSeries("cpu", Map.of()));
            assertThrows(ZTsdbException.class, () -> nodes[0].compactRange("", 0, 10));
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
    void adminFailureReportsFailedReplicas(@TempDir Path tmp) {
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
                    .requestTimeoutMillis(1200).build();
            for (int i = 0; i < n; i++) {
                nodes[i] = new ClusterNode(dbs[i], servers[i], config, urls[i]);
            }
            nodes[0].write("disk", 1000, Map.of("host", "a"), Map.of("v", 1.0));
            List<String> owners = nodes[0].owners("disk");
            int failedIdx = indexOf(urls, owners.get(0));
            nodes[failedIdx].stopHttp();
            int caller = (failedIdx + 1) % n;

            ZTsdbException delEx = assertThrows(ZTsdbException.class,
                    () -> nodes[caller].deleteRange("disk", 0, 2000));
            assertTrue(delEx.getMessage().contains("失败副本"), delEx.getMessage());
            assertTrue(delEx.getMessage().contains(owners.get(0)), delEx.getMessage());

            ZTsdbException compEx = assertThrows(ZTsdbException.class,
                    () -> nodes[caller].compactRange("disk", 0, 10_000));
            assertTrue(compEx.getMessage().contains("失败副本"), compEx.getMessage());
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

    private static int indexOf(String[] arr, String value) {
        for (int i = 0; i < arr.length; i++) if (arr[i].equals(value)) return i;
        throw new IllegalStateException("not found: " + value);
    }
}
