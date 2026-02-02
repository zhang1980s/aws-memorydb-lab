package com.example.memorydb;

import com.example.memorydb.model.DisconnectEvent;
import com.example.memorydb.service.ConnectionMonitorService;
import com.example.memorydb.service.DataLoaderService;
import com.example.memorydb.service.UpgradeService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

import java.security.Security;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

@SpringBootApplication
public class MemoryDbUpgradeTestApplication implements CommandLineRunner {

    @Value("${memorydb.cluster-name}")
    private String clusterName;

    @Value("${memorydb.endpoint}")
    private String endpoint;

    @Value("${memorydb.port:6379}")
    private int port;

    @Value("${memorydb.target-node-type:db.r7g.xlarge}")
    private String targetNodeType;

    @Value("${memorydb.data-size-gb:6}")
    private int dataSizeGb;

    @Value("${memorydb.skip-data-load:false}")
    private boolean skipDataLoad;

    private final ConnectionMonitorService connectionMonitor;
    private final DataLoaderService dataLoader;
    private final UpgradeService upgradeService;

    public MemoryDbUpgradeTestApplication(
            ConnectionMonitorService connectionMonitor,
            DataLoaderService dataLoader,
            UpgradeService upgradeService) {
        this.connectionMonitor = connectionMonitor;
        this.dataLoader = dataLoader;
        this.upgradeService = upgradeService;
    }

    public static void main(String[] args) {
        // Set JVM DNS cache TTL to 5 seconds to ensure fresh DNS lookups during failover
        // Default is -1 (cache forever) which causes issues when IPs change
        // IMPORTANT: Must be set BEFORE any DNS lookups occur
        Security.setProperty("networkaddress.cache.ttl", "5");
        Security.setProperty("networkaddress.cache.negative.ttl", "1");

        SpringApplication.run(MemoryDbUpgradeTestApplication.class, args);
    }

    /**
     * Get the effective JVM DNS cache TTL.
     * Returns the value that will be used for DNS caching.
     */
    private static String getJvmDnsCacheTtl() {
        String ttl = Security.getProperty("networkaddress.cache.ttl");
        if (ttl == null) {
            // Check system property as fallback
            ttl = System.getProperty("sun.net.inetaddr.ttl");
        }
        if (ttl == null) {
            ttl = "-1 (forever - DEFAULT)";
        } else if (ttl.equals("-1")) {
            ttl = "-1 (forever)";
        } else if (ttl.equals("0")) {
            ttl = "0 (no cache)";
        } else {
            ttl = ttl + "s";
        }
        return ttl;
    }

    private static String getJvmDnsNegativeCacheTtl() {
        String ttl = Security.getProperty("networkaddress.cache.negative.ttl");
        if (ttl == null) {
            ttl = System.getProperty("sun.net.inetaddr.negative.ttl");
        }
        if (ttl == null) {
            ttl = "10s (DEFAULT)";
        } else if (ttl.equals("-1")) {
            ttl = "-1 (forever)";
        } else if (ttl.equals("0")) {
            ttl = "0 (no cache)";
        } else {
            ttl = ttl + "s";
        }
        return ttl;
    }

    @Override
    public void run(String... args) throws Exception {
        printHeader();

        try {
            upgradeService.initialize();

            System.out.println("\nFetching cluster information...");
            UpgradeService.ClusterInfo clusterInfo = upgradeService.getClusterInfo(clusterName);
            System.out.printf("Cluster endpoint: %s:%d%n", clusterInfo.endpointAddress(), clusterInfo.endpointPort());
            System.out.printf("Current node type: %s%n", clusterInfo.nodeType());
            System.out.printf("Cluster status: %s%n", clusterInfo.status());

            System.out.println("\nNode Information:");
            System.out.println("------------------------------------------------------------");
            var nodeDetails = upgradeService.getNodeDetails(clusterName);
            for (UpgradeService.NodeInfo node : nodeDetails) {
                System.out.printf("  [%s] %s (%s)%n", node.role(), node.nodeName(), node.availabilityZone());
                System.out.printf("         Endpoint: %s:%d%n", node.endpoint(), node.port());
                System.out.printf("         IP: %s%n", node.ip());
            }
            System.out.println("------------------------------------------------------------");

            System.out.println("\nStarting connection monitor...");
            connectionMonitor.start();

            if (!skipDataLoad) {
                if (dataLoader.dataExists(connectionMonitor.getConnection())) {
                    System.out.println("\nTest data already exists. Use --skip-data-load=true to skip data verification.");
                }
                dataLoader.loadData(connectionMonitor.getConnection(), dataSizeGb);
            } else {
                System.out.println("\nSkipping data load (--skip-data-load=true)");
            }

            Instant upgradeStart = upgradeService.triggerUpgrade(clusterName, targetNodeType);
            Instant upgradeEnd = upgradeService.waitForUpgradeComplete(clusterName, targetNodeType);

            // Wait for connections to be re-established before finalizing
            System.out.println("\nWaiting for client connections to be re-established...");
            boolean reconnected = connectionMonitor.waitForReconnection(120); // 2 minute timeout

            if (!reconnected) {
                System.out.println("WARNING: Not all connections were re-established within timeout");
            }

            // Record the actual reconnection time
            Instant actualEnd = Instant.now();

            // Finalize any ongoing disconnect events before printing results
            connectionMonitor.finalizeEvents();
            printResults(upgradeStart, upgradeEnd, actualEnd, reconnected);

        } finally {
            connectionMonitor.stop();
            upgradeService.close();
        }
    }

    private void printHeader() {
        System.out.println("============================================================");
        System.out.println("MemoryDB Upgrade Disconnect Time Test");
        System.out.println("============================================================");
        System.out.printf("Cluster: %s%n", clusterName);
        System.out.printf("Endpoint: %s:%d%n", endpoint, port);
        System.out.printf("Target node type: %s%n", targetNodeType);
        System.out.printf("Data size: %d GB%n", dataSizeGb);
        System.out.println("Monitoring: PRIMARY (XADD) + REPLICA (XREADGROUP)");
        System.out.println("Topology refresh: periodic=30s, adaptive triggers enabled");
        System.out.println("DNS resolver: fresh lookup on each connection");
        System.out.printf("JVM DNS cache TTL: %s (negative: %s)%n",
                getJvmDnsCacheTtl(), getJvmDnsNegativeCacheTtl());
        System.out.println("============================================================");
    }

    private void printResults(Instant upgradeStart, Instant upgradeEnd, Instant actualEnd, boolean fullyReconnected) {
        Duration totalUpgradeTime = Duration.between(upgradeStart, upgradeEnd);
        Duration timeToReconnect = Duration.between(upgradeEnd, actualEnd);

        System.out.println("\n============================================================");
        System.out.println("RESULTS");
        System.out.println("============================================================");
        System.out.printf("Upgrade start: %s%n", upgradeStart);
        System.out.printf("Cluster available: %s%n", upgradeEnd);
        System.out.printf("Client reconnected: %s%n", actualEnd);
        System.out.printf("Total upgrade time (API): %.2f seconds (%.2f minutes)%n",
            totalUpgradeTime.toMillis() / 1000.0,
            totalUpgradeTime.toMinutes() + (totalUpgradeTime.toSecondsPart() / 60.0));
        System.out.printf("Time to reconnect after available: %.2f seconds%n",
            timeToReconnect.toMillis() / 1000.0);
        System.out.printf("Fully reconnected: %s%n", fullyReconnected ? "YES" : "NO");

        connectionMonitor.printSummary();
        System.out.println("============================================================");
    }
}
