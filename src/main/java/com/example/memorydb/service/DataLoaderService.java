package com.example.memorydb.service;

import io.lettuce.core.RedisFuture;
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection;
import io.lettuce.core.cluster.api.async.RedisAdvancedClusterAsyncCommands;
import io.lettuce.core.cluster.api.sync.RedisAdvancedClusterCommands;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Service
public class DataLoaderService {

    private static final Logger log = LoggerFactory.getLogger(DataLoaderService.class);
    private static final int VALUE_SIZE_BYTES = 1024; // 1KB per value
    private static final int BATCH_SIZE = 1000;
    private static final int PROGRESS_INTERVAL = 100_000;

    private final String testValue;

    public DataLoaderService() {
        this.testValue = "X".repeat(VALUE_SIZE_BYTES);
    }

    public void loadData(StatefulRedisClusterConnection<String, String> connection, int dataSizeGb) {
        long totalBytes = (long) dataSizeGb * 1024 * 1024 * 1024;
        long totalKeys = totalBytes / VALUE_SIZE_BYTES;

        System.out.printf("%nLoading %dGB test data (%,d keys)...%n", dataSizeGb, totalKeys);

        RedisAdvancedClusterAsyncCommands<String, String> async = connection.async();
        async.setAutoFlushCommands(false);

        long startTime = System.currentTimeMillis();
        List<RedisFuture<String>> futures = new ArrayList<>(BATCH_SIZE);

        try {
            for (long i = 0; i < totalKeys; i++) {
                String key = "test:data:" + i;
                futures.add(async.set(key, testValue));

                if (futures.size() >= BATCH_SIZE) {
                    async.flushCommands();
                    awaitFutures(futures);
                    futures.clear();
                }

                if ((i + 1) % PROGRESS_INTERVAL == 0) {
                    long elapsed = System.currentTimeMillis() - startTime;
                    double keysPerMs = (double) (i + 1) / elapsed;
                    long remainingKeys = totalKeys - (i + 1);
                    double etaMinutes = (remainingKeys / keysPerMs) / 60000.0;
                    double percentComplete = ((double) (i + 1) / totalKeys) * 100;

                    System.out.printf("  Loaded %,d/%,d keys (%.1f%%) - ETA: %.1f min%n",
                        i + 1, totalKeys, percentComplete, etaMinutes);
                }
            }

            if (!futures.isEmpty()) {
                async.flushCommands();
                awaitFutures(futures);
            }

            long elapsed = System.currentTimeMillis() - startTime;
            System.out.printf("Data loading complete in %.1f minutes%n", elapsed / 60000.0);

            verifyDataLoaded(connection, dataSizeGb);

        } finally {
            async.setAutoFlushCommands(true);
        }
    }

    private void awaitFutures(List<RedisFuture<String>> futures) {
        for (RedisFuture<String> future : futures) {
            try {
                future.get(30, TimeUnit.SECONDS);
            } catch (Exception e) {
                log.warn("Failed to set key: {}", e.getMessage());
            }
        }
    }

    private void verifyDataLoaded(StatefulRedisClusterConnection<String, String> connection, int expectedGb) {
        RedisAdvancedClusterCommands<String, String> sync = connection.sync();

        try {
            String info = sync.info("memory");
            for (String line : info.split("\n")) {
                if (line.startsWith("used_memory_human:")) {
                    String memoryUsed = line.split(":")[1].trim();
                    System.out.printf("Cluster memory usage: %s%n", memoryUsed);
                    break;
                }
            }
        } catch (Exception e) {
            log.warn("Could not verify memory usage: {}", e.getMessage());
        }
    }

    public boolean dataExists(StatefulRedisClusterConnection<String, String> connection) {
        try {
            RedisAdvancedClusterCommands<String, String> sync = connection.sync();
            return sync.exists("test:data:0") > 0;
        } catch (Exception e) {
            return false;
        }
    }
}
