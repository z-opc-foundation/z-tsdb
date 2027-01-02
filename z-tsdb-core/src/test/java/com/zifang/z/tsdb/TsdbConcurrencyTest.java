package com.zifang.z.tsdb;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

class TsdbConcurrencyTest {

    private static Map<String, String> tags(Object... kv) {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], (String) kv[i + 1]);
        return m;
    }

    private static Map<String, Object> fields(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
        return m;
    }

    @Test
    void concurrentWritersReadersAndFlush() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(7);
        ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        try (Tsdb db = Tsdb.inMemory(1000)) {
            int writers = 4;
            int perWriter = 250;
            CountDownLatch start = new CountDownLatch(1);
            AtomicBoolean done = new AtomicBoolean(false);
            List<java.util.concurrent.Future<?>> futures = new ArrayList<>();
            List<java.util.concurrent.Future<?>> writerFutures = new ArrayList<>();
            for (int w = 0; w < writers; w++) {
                final int id = w;
                var f = pool.submit(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < perWriter; i++) {
                            db.write("m", (long) i * 10L, tags("host", "h" + (id % 2)),
                                    fields("v", (double) (id * perWriter + i)));
                        }
                    } catch (Throwable t) {
                        errors.add(t);
                    }
                });
                futures.add(f);
                writerFutures.add(f);
            }
            for (int r = 0; r < 2; r++) {
                futures.add(pool.submit(() -> {
                    try {
                        start.await();
                        while (!done.get()) {
                            db.queryRaw("m", 0, 100_000, Map.of());
                            db.query(TsQuery.builder("m").range(0, 100_000).field("v").interval(1000)
                                    .agg(TsQuery.Agg.AVG).groupBy("host"));
                            db.count("m", 0, 100_000, Map.of());
                            db.latest("m", Map.of());
                        }
                    } catch (Throwable t) {
                        errors.add(t);
                    }
                }));
            }
            futures.add(pool.submit(() -> {
                try {
                    start.await();
                    while (!done.get()) {
                        db.flush();
                        Thread.sleep(2);
                    }
                } catch (Throwable t) {
                    errors.add(t);
                }
            }));
            start.countDown();
            for (var f : writerFutures) f.get(30, TimeUnit.SECONDS);
            done.set(true);
            for (var f : futures) f.get(10, TimeUnit.SECONDS);
            assertTrue(errors.isEmpty(), "并发操作不应抛异常: " + errors);
            // host=h0: 两写线程写同一批 (host, ts) 键 → last-write-wins 后 250 条；h1 同理
            assertEquals(writers * perWriter / 2, db.count("m", 0, Long.MAX_VALUE, Map.of()));
            assertEquals(perWriter, db.count("m", 0, Long.MAX_VALUE, Map.of("host", "h0")));
            assertEquals(perWriter, db.count("m", 0, Long.MAX_VALUE, Map.of("host", "h1")));
        } finally {
            pool.shutdownNow();
        }
    }
}
