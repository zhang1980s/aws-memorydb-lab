package com.example.memorydb.service;

import io.lettuce.core.RedisURI;
import io.lettuce.core.cluster.RedisClusterClient;
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.memorydb.MemoryDbClient;
import software.amazon.awssdk.services.memorydb.model.*;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import java.time.Instant;
import java.time.format.DateTimeFormatter;

@Service
public class UpgradeService {

    private static final Logger log = LoggerFactory.getLogger(UpgradeService.class);
    private static final DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final int POLL_INTERVAL_SECONDS = 30;

    @Value("${memorydb.region:us-east-1}")
    private String region;

    @Value("${memorydb.endpoint}")
    private String endpoint;

    @Value("${memorydb.port:6379}")
    private int port;

    private MemoryDbClient memoryDbClient;

    public void initialize() {
        this.memoryDbClient = MemoryDbClient.builder()
            .region(Region.of(region))
            .build();
    }

    public ClusterInfo getClusterInfo(String clusterName) {
        DescribeClustersRequest request = DescribeClustersRequest.builder()
            .clusterName(clusterName)
            .build();

        DescribeClustersResponse response = memoryDbClient.describeClusters(request);

        if (response.clusters().isEmpty()) {
            throw new RuntimeException("Cluster not found: " + clusterName);
        }

        Cluster cluster = response.clusters().get(0);
        return new ClusterInfo(
            cluster.name(),
            cluster.status(),
            cluster.nodeType(),
            cluster.clusterEndpoint().address(),
            cluster.clusterEndpoint().port()
        );
    }

    public List<NodeInfo> getNodeDetails(String clusterName) {
        DescribeClustersRequest request = DescribeClustersRequest.builder()
            .clusterName(clusterName)
            .showShardDetails(true)
            .build();

        DescribeClustersResponse response = memoryDbClient.describeClusters(request);

        if (response.clusters().isEmpty()) {
            throw new RuntimeException("Cluster not found: " + clusterName);
        }

        // Query Redis to get actual node roles (IP -> role mapping)
        Map<String, String> ipRoleMap = queryNodeRolesFromRedis();

        Cluster cluster = response.clusters().get(0);
        List<NodeInfo> nodeInfoList = new ArrayList<>();

        if (cluster.shards() != null) {
            for (Shard shard : cluster.shards()) {
                if (shard.nodes() != null) {
                    for (Node node : shard.nodes()) {
                        String nodeEndpoint = node.endpoint() != null ? node.endpoint().address() : "N/A";
                        int nodePort = node.endpoint() != null ? node.endpoint().port() : 0;
                        String ip = resolveIp(nodeEndpoint);

                        // Determine role from Redis CLUSTER NODES output
                        String role = ipRoleMap.getOrDefault(ip, "UNKNOWN");

                        nodeInfoList.add(new NodeInfo(
                            shard.name(),
                            node.name(),
                            role,
                            nodeEndpoint,
                            nodePort,
                            ip,
                            node.status(),
                            node.availabilityZone()
                        ));
                    }
                }
            }
        }
        return nodeInfoList;
    }

    /**
     * Query Redis CLUSTER NODES command to determine which nodes are primary/replica.
     * Returns a map of IP address to role (PRIMARY or REPLICA).
     */
    private Map<String, String> queryNodeRolesFromRedis() {
        Map<String, String> ipRoleMap = new HashMap<>();

        RedisURI redisUri = RedisURI.builder()
            .withHost(endpoint)
            .withPort(port)
            .withTimeout(Duration.ofSeconds(10))
            .build();

        try (RedisClusterClient clusterClient = RedisClusterClient.create(redisUri);
             StatefulRedisClusterConnection<String, String> connection = clusterClient.connect()) {

            // Execute CLUSTER NODES command
            String clusterNodes = connection.sync().clusterNodes();

            // Parse the output to extract IP and role
            // Format: <node-id> <ip:port@cport> <flags> <master-id> <ping-sent> <pong-recv> <config-epoch> <link-state> <slot>
            for (String line : clusterNodes.split("\n")) {
                String[] parts = line.trim().split("\\s+");
                if (parts.length >= 3) {
                    // Extract IP from ip:port@cport format
                    String ipPort = parts[1];
                    String ip = ipPort.split(":")[0];

                    // Extract role from flags (e.g., "master", "slave", "myself,master")
                    String flags = parts[2];
                    String role;
                    if (flags.contains("master")) {
                        role = "PRIMARY";
                    } else if (flags.contains("slave") || flags.contains("replica")) {
                        role = "REPLICA";
                    } else {
                        role = "UNKNOWN";
                    }

                    ipRoleMap.put(ip, role);
                }
            }
        } catch (Exception e) {
            log.warn("Failed to query node roles from Redis: {}. Using UNKNOWN for all nodes.", e.getMessage());
        }

        return ipRoleMap;
    }

    private String resolveIp(String hostname) {
        if (hostname == null || hostname.equals("N/A")) {
            return "N/A";
        }
        try {
            InetAddress[] addresses = InetAddress.getAllByName(hostname);
            if (addresses.length > 0) {
                return addresses[0].getHostAddress();
            }
        } catch (UnknownHostException e) {
            log.warn("Failed to resolve IP for hostname: {}", hostname);
        }
        return "UNRESOLVED";
    }

    public Instant triggerUpgrade(String clusterName, String targetNodeType) {
        System.out.printf("%n[%s] Starting upgrade to %s...%n", formatNow(), targetNodeType);
        System.out.printf("Triggering upgrade to %s...%n", targetNodeType);

        UpdateClusterRequest request = UpdateClusterRequest.builder()
            .clusterName(clusterName)
            .nodeType(targetNodeType)
            .build();

        Instant startTime = Instant.now();
        memoryDbClient.updateCluster(request);

        return startTime;
    }

    public Instant waitForUpgradeComplete(String clusterName, String targetNodeType) {
        System.out.println("Waiting for cluster to become available...");

        while (true) {
            try {
                Thread.sleep(POLL_INTERVAL_SECONDS * 1000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Interrupted while waiting for upgrade", e);
            }

            ClusterInfo info = getClusterInfo(clusterName);
            System.out.printf("[%s] Cluster status: %s, Node type: %s%n",
                formatNow(), info.status(), info.nodeType());

            if ("available".equalsIgnoreCase(info.status()) &&
                targetNodeType.equalsIgnoreCase(info.nodeType())) {
                System.out.println("Cluster is now available");
                return Instant.now();
            }
        }
    }

    public void close() {
        if (memoryDbClient != null) {
            memoryDbClient.close();
        }
    }

    private String formatNow() {
        return formatter.format(java.time.LocalDateTime.now());
    }

    public record ClusterInfo(
        String name,
        String status,
        String nodeType,
        String endpointAddress,
        int endpointPort
    ) {}

    public record NodeInfo(
        String shardName,
        String nodeName,
        String role,
        String endpoint,
        int port,
        String ip,
        String status,
        String availabilityZone
    ) {}
}
