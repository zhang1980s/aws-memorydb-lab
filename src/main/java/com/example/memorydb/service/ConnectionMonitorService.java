package com.example.memorydb.service;

import com.example.memorydb.model.DisconnectEvent;
import com.example.memorydb.model.IoEvent;
import io.lettuce.core.Consumer;
import io.lettuce.core.ReadFrom;
import io.lettuce.core.RedisURI;
import io.lettuce.core.StreamMessage;
import io.lettuce.core.XAddArgs;
import io.lettuce.core.XGroupCreateArgs;
import io.lettuce.core.XReadArgs;
import io.lettuce.core.cluster.ClusterClientOptions;
import io.lettuce.core.cluster.ClusterTopologyRefreshOptions;
import io.lettuce.core.cluster.RedisClusterClient;
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection;
import io.lettuce.core.cluster.api.sync.RedisAdvancedClusterCommands;
import io.lettuce.core.resource.ClientResources;
import io.lettuce.core.resource.DnsResolver;
import io.lettuce.core.resource.DnsResolvers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

@Service
public class ConnectionMonitorService {

    private static final Logger log = LoggerFactory.getLogger(ConnectionMonitorService.class);
    private static final DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");
    private static final DateTimeFormatter timeOnly = DateTimeFormatter.ofPattern("HH:mm:ss").withZone(ZoneId.systemDefault());
    private static final String STREAM_KEY_PREFIX = "monitor:stream:";
    private static final String CONSUMER_GROUP = "monitor-group";
    private static final String CONSUMER_NAME = "monitor-consumer";
    private static final long STREAM_MAXLEN = 10000;
    private static final int CONSECUTIVE_THRESHOLD = 3;

    @Value("${memorydb.endpoint}")
    private String endpoint;

    @Value("${memorydb.port}")
    private int port;

    private ClientResources clientResources;
    private RedisClusterClient clusterClient;
    private StatefulRedisClusterConnection<String, String> primaryConnection;
    private StatefulRedisClusterConnection<String, String> replicaConnection;

    // Primary tracking
    private final List<DisconnectEvent> primaryDisconnectEvents = new CopyOnWriteArrayList<>();
    private final List<IoEvent> primaryErrors = new CopyOnWriteArrayList<>();
    private final AtomicBoolean primaryConnected = new AtomicBoolean(false);
    private final AtomicReference<Instant> primaryLastDisconnectTime = new AtomicReference<>();
    private final AtomicLong primaryWriteCount = new AtomicLong(0);
    private final AtomicLong primaryWriteErrors = new AtomicLong(0);
    private final AtomicInteger primaryConsecutiveFailures = new AtomicInteger(0);
    private final AtomicInteger primaryConsecutiveSuccesses = new AtomicInteger(0);

    // Replica tracking
    private final List<DisconnectEvent> replicaDisconnectEvents = new CopyOnWriteArrayList<>();
    private final List<IoEvent> replicaErrors = new CopyOnWriteArrayList<>();
    private final AtomicBoolean replicaConnected = new AtomicBoolean(false);
    private final AtomicReference<Instant> replicaLastDisconnectTime = new AtomicReference<>();
    private final AtomicLong replicaReadCount = new AtomicLong(0);
    private final AtomicLong replicaReadErrors = new AtomicLong(0);
    private final AtomicInteger replicaConsecutiveFailures = new AtomicInteger(0);
    private final AtomicInteger replicaConsecutiveSuccesses = new AtomicInteger(0);

    private ScheduledExecutorService monitorExecutor;
    private volatile boolean monitoring = false;
    private String streamKey;
    private Instant monitorStartTime;
    private final AtomicLong messageSequence = new AtomicLong(0);

    // DNS tracking - per hostname to avoid false positives
    private final AtomicLong dnsLookupCount = new AtomicLong(0);
    private final List<DnsResolutionEvent> dnsResolutionEvents = new CopyOnWriteArrayList<>();
    private final AtomicReference<Instant> lastDnsLookupTime = new AtomicReference<>();
    private final ConcurrentHashMap<String, String> lastResolvedIpsPerHost = new ConcurrentHashMap<>();

    // DNS resolution event record
    public record DnsResolutionEvent(
            Instant timestamp,
            String hostname,
            List<String> resolvedIps,
            long lookupTimeMs,
            boolean ipChanged
    ) {
        @Override
        public String toString() {
            String host = hostname.length() > 30
                    ? hostname.substring(0, 15) + "..." + hostname.substring(hostname.length() - 12)
                    : hostname;
            return String.format("%s %s -> %s (%dms)%s",
                    timestamp.toString().substring(11, 23),
                    host,
                    String.join(",", resolvedIps),
                    lookupTimeMs,
                    ipChanged ? " [IP CHANGED]" : "");
        }
    }

    public void start() {
        log.info("Connecting to MemoryDB cluster at {}:{}", endpoint, port);

        // Configure DNS resolver to resolve hostnames fresh on each connection
        // This prevents caching stale IPs during failover
        // DnsResolvers.JVM_DEFAULT uses InetAddress.getAllByName() which respects JVM DNS cache TTL
        DnsResolver dnsResolver = hostname -> {
            long startTime = System.currentTimeMillis();
            try {
                // Always perform fresh DNS lookup
                InetAddress[] addresses = InetAddress.getAllByName(hostname);
                long lookupTime = System.currentTimeMillis() - startTime;

                // Track DNS resolution per hostname to avoid false positives
                List<String> ips = Arrays.stream(addresses)
                        .map(InetAddress::getHostAddress)
                        .sorted() // Sort for consistent comparison
                        .toList();
                String currentIps = String.join(",", ips);
                String previousIps = lastResolvedIpsPerHost.put(hostname, currentIps);
                boolean ipChanged = previousIps != null && !previousIps.equals(currentIps);

                dnsLookupCount.incrementAndGet();
                lastDnsLookupTime.set(Instant.now());

                DnsResolutionEvent event = new DnsResolutionEvent(
                        Instant.now(), hostname, ips, lookupTime, ipChanged);
                dnsResolutionEvents.add(event);

                if (ipChanged) {
                    log.info("[{}] DNS IP CHANGED for {}: {} (was: {})",
                            formatNow(), hostname, currentIps, previousIps);
                } else {
                    log.debug("DNS resolved {} -> {} ({}ms)", hostname, currentIps, lookupTime);
                }

                return addresses;
            } catch (UnknownHostException e) {
                long lookupTime = System.currentTimeMillis() - startTime;
                log.warn("DNS resolution failed for {}: {} ({}ms)", hostname, e.getMessage(), lookupTime);
                dnsResolutionEvents.add(new DnsResolutionEvent(
                        Instant.now(), hostname, List.of("FAILED"), lookupTime, false));
                return new InetAddress[0];
            }
        };

        clientResources = ClientResources.builder()
                .dnsResolver(dnsResolver)
                .build();

        RedisURI redisUri = RedisURI.builder()
                .withHost(endpoint)
                .withPort(port)
                .build();

        clusterClient = RedisClusterClient.create(clientResources, redisUri);
        log.info("[{}] Configured DNS resolver: fresh lookup on each connection", formatNow());

        // Configure topology refresh for faster failover detection
        ClusterTopologyRefreshOptions topologyRefreshOptions = ClusterTopologyRefreshOptions.builder()
                // Periodic refresh every 30 seconds
                .enablePeriodicRefresh(Duration.ofSeconds(30))
                // Enable all adaptive refresh triggers for faster failover
                .enableAllAdaptiveRefreshTriggers()
                // Refresh timeout
                .refreshTriggersReconnectAttempts(3)
                // Close stale connections
                .closeStaleConnections(true)
                .build();

        ClusterClientOptions clientOptions = ClusterClientOptions.builder()
                .topologyRefreshOptions(topologyRefreshOptions)
                // Auto-reconnect on disconnect
                .autoReconnect(true)
                // Validate cluster node membership
                .validateClusterNodeMembership(true)
                .build();

        clusterClient.setOptions(clientOptions);
        log.info("[{}] Configured cluster topology refresh: periodic=30s, adaptive triggers enabled", formatNow());

        primaryConnection = clusterClient.connect();
        primaryConnection.setReadFrom(ReadFrom.UPSTREAM);
        primaryConnected.set(true);
        log.info("[{}] PRIMARY: CONNECTED (writes via XADD)", formatNow());

        replicaConnection = clusterClient.connect();
        replicaConnection.setReadFrom(ReadFrom.REPLICA_PREFERRED);
        replicaConnected.set(true);
        log.info("[{}] REPLICA: CONNECTED (reads via XREADGROUP)", formatNow());

        streamKey = STREAM_KEY_PREFIX + UUID.randomUUID().toString().substring(0, 8);
        monitorStartTime = Instant.now();

        // Initialize stream with consumer group
        initializeStream();
        startMonitor();
    }

    private void initializeStream() {
        RedisAdvancedClusterCommands<String, String> commands = primaryConnection.sync();
        try {
            // Create stream with initial message and consumer group
            commands.xadd(streamKey, Map.of("init", "true"));
            commands.xgroupCreate(XReadArgs.StreamOffset.from(streamKey, "0-0"), CONSUMER_GROUP,
                    XGroupCreateArgs.Builder.mkstream());
            log.info("[{}] Stream initialized: {} with consumer group: {}", formatNow(), streamKey, CONSUMER_GROUP);
        } catch (Exception e) {
            // Group may already exist, try to create stream only
            if (e.getMessage() != null && e.getMessage().contains("BUSYGROUP")) {
                log.info("[{}] Consumer group already exists, continuing...", formatNow());
            } else {
                log.warn("[{}] Stream initialization warning: {}", formatNow(), e.getMessage());
            }
        }
    }

    private void startMonitor() {
        monitoring = true;
        monitorExecutor = Executors.newScheduledThreadPool(2);
        monitorExecutor.scheduleAtFixedRate(this::testPrimaryWrite, 0, 500, TimeUnit.MILLISECONDS);
        monitorExecutor.scheduleAtFixedRate(this::testReplicaRead, 0, 500, TimeUnit.MILLISECONDS);
    }

    private void testPrimaryWrite() {
        if (!monitoring) return;
        try {
            long seq = messageSequence.incrementAndGet();
            Map<String, String> message = Map.of(
                    "seq", String.valueOf(seq),
                    "ts", String.valueOf(System.currentTimeMillis()),
                    "data", "monitor-" + seq
            );
            // XADD with MAXLEN to prevent unbounded growth
            primaryConnection.sync().xadd(streamKey, XAddArgs.Builder.maxlen(STREAM_MAXLEN).approximateTrimming(), message);
            primaryWriteCount.incrementAndGet();
            primaryConsecutiveFailures.set(0);
            if (!primaryConnected.get() && primaryConsecutiveSuccesses.incrementAndGet() >= CONSECUTIVE_THRESHOLD) {
                handlePrimaryConnected();
            }
        } catch (Exception e) {
            primaryWriteErrors.incrementAndGet();
            primaryErrors.add(IoEvent.failure(IoEvent.EventType.WRITE, e));
            primaryConsecutiveSuccesses.set(0);
            if (primaryConnected.get() && primaryConsecutiveFailures.incrementAndGet() >= CONSECUTIVE_THRESHOLD) {
                handlePrimaryDisconnected(e);
            }
        }
    }

    private void testReplicaRead() {
        if (!monitoring) return;
        try {
            // XREADGROUP - read new messages from consumer group (non-blocking with COUNT 1)
            List<StreamMessage<String, String>> messages = replicaConnection.sync().xreadgroup(
                    Consumer.from(CONSUMER_GROUP, CONSUMER_NAME),
                    XReadArgs.Builder.count(1),
                    XReadArgs.StreamOffset.lastConsumed(streamKey)
            );

            // Acknowledge messages if any were read
            if (messages != null && !messages.isEmpty()) {
                for (StreamMessage<String, String> msg : messages) {
                    replicaConnection.sync().xack(streamKey, CONSUMER_GROUP, msg.getId());
                }
            }

            replicaReadCount.incrementAndGet();
            replicaConsecutiveFailures.set(0);
            if (!replicaConnected.get() && replicaConsecutiveSuccesses.incrementAndGet() >= CONSECUTIVE_THRESHOLD) {
                handleReplicaConnected();
            }
        } catch (Exception e) {
            replicaReadErrors.incrementAndGet();
            replicaErrors.add(IoEvent.failure(IoEvent.EventType.READ, e));
            replicaConsecutiveSuccesses.set(0);
            if (replicaConnected.get() && replicaConsecutiveFailures.incrementAndGet() >= CONSECUTIVE_THRESHOLD) {
                handleReplicaDisconnected(e);
            }
        }
    }

    private synchronized void handlePrimaryConnected() {
        if (!primaryConnected.getAndSet(true)) {
            Instant disconnectTime = primaryLastDisconnectTime.getAndSet(null);
            if (disconnectTime != null) {
                DisconnectEvent event = DisconnectEvent.of(disconnectTime, Instant.now());
                primaryDisconnectEvents.add(event);
                log.info("[{}] PRIMARY: RECONNECTED (%.2fs)", formatNow(), event.durationSeconds());
            }
        }
    }

    private synchronized void handlePrimaryDisconnected(Exception e) {
        if (primaryConnected.getAndSet(false)) {
            primaryLastDisconnectTime.set(Instant.now());
            log.info("[{}] PRIMARY: DISCONNECTED ({})", formatNow(), e.getClass().getSimpleName());
        }
    }

    private synchronized void handleReplicaConnected() {
        if (!replicaConnected.getAndSet(true)) {
            Instant disconnectTime = replicaLastDisconnectTime.getAndSet(null);
            if (disconnectTime != null) {
                DisconnectEvent event = DisconnectEvent.of(disconnectTime, Instant.now());
                replicaDisconnectEvents.add(event);
                log.info("[{}] REPLICA: RECONNECTED (%.2fs)", formatNow(), event.durationSeconds());
            }
        }
    }

    private synchronized void handleReplicaDisconnected(Exception e) {
        if (replicaConnected.getAndSet(false)) {
            replicaLastDisconnectTime.set(Instant.now());
            log.info("[{}] REPLICA: DISCONNECTED ({})", formatNow(), e.getClass().getSimpleName());
        }
    }

    public void finalizeEvents() {
        Instant now = Instant.now();
        Instant pd = primaryLastDisconnectTime.getAndSet(null);
        if (pd != null) primaryDisconnectEvents.add(DisconnectEvent.of(pd, now));
        Instant rd = replicaLastDisconnectTime.getAndSet(null);
        if (rd != null) replicaDisconnectEvents.add(DisconnectEvent.of(rd, now));
    }

    /**
     * Check if both PRIMARY and REPLICA connections are currently connected.
     */
    public boolean isFullyConnected() {
        return primaryConnected.get() && replicaConnected.get();
    }

    /**
     * Check if PRIMARY connection is currently connected.
     */
    public boolean isPrimaryConnected() {
        return primaryConnected.get();
    }

    /**
     * Check if REPLICA connection is currently connected.
     */
    public boolean isReplicaConnected() {
        return replicaConnected.get();
    }

    /**
     * Wait for both PRIMARY and REPLICA connections to be re-established after a failover.
     *
     * @param timeoutSeconds Maximum time to wait for reconnection
     * @return true if both connections were re-established within timeout, false otherwise
     */
    public boolean waitForReconnection(int timeoutSeconds) {
        log.info("[{}] Waiting for connections to be re-established (timeout: {}s)...", formatNow(), timeoutSeconds);

        Instant deadline = Instant.now().plusSeconds(timeoutSeconds);

        while (Instant.now().isBefore(deadline)) {
            boolean primaryOk = primaryConnected.get();
            boolean replicaOk = replicaConnected.get();

            if (primaryOk && replicaOk) {
                log.info("[{}] Both PRIMARY and REPLICA connections re-established", formatNow());
                return true;
            }

            // Log status every 10 seconds
            if (Instant.now().getEpochSecond() % 10 == 0) {
                log.info("[{}] Waiting for reconnection - PRIMARY: {}, REPLICA: {}",
                        formatNow(),
                        primaryOk ? "CONNECTED" : "DISCONNECTED",
                        replicaOk ? "CONNECTED" : "DISCONNECTED");
            }

            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }

        log.warn("[{}] Timeout waiting for reconnection - PRIMARY: {}, REPLICA: {}",
                formatNow(),
                primaryConnected.get() ? "CONNECTED" : "DISCONNECTED",
                replicaConnected.get() ? "CONNECTED" : "DISCONNECTED");
        return false;
    }

    public StatefulRedisClusterConnection<String, String> getConnection() {
        return primaryConnection;
    }

    public void stop() {
        monitoring = false;
        if (monitorExecutor != null) {
            monitorExecutor.shutdown();
            try { monitorExecutor.awaitTermination(5, TimeUnit.SECONDS); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        // Clean up stream and consumer group
        try {
            if (primaryConnection != null) {
                primaryConnection.sync().xgroupDestroy(streamKey, CONSUMER_GROUP);
                primaryConnection.sync().del(streamKey);
                log.info("Cleaned up stream: {} and consumer group: {}", streamKey, CONSUMER_GROUP);
            }
        } catch (Exception e) {
            log.debug("Stream cleanup warning: {}", e.getMessage());
        }
        if (primaryConnection != null) primaryConnection.close();
        if (replicaConnection != null) replicaConnection.close();
        if (clusterClient != null) clusterClient.shutdown();
        if (clientResources != null) clientResources.shutdown();
    }

    private String formatNow() {
        return formatter.format(java.time.LocalDateTime.now());
    }

    public void printSummary() {
        printNodeSummary("PRIMARY", "WRITE", primaryWriteCount.get(), primaryWriteErrors.get(),
            primaryDisconnectEvents, primaryErrors);
        printNodeSummary("REPLICA", "READ", replicaReadCount.get(), replicaReadErrors.get(),
            replicaDisconnectEvents, replicaErrors);
        printDnsSummary();
    }

    private void printDnsSummary() {
        System.out.printf("%nDNS RESOLUTION STATISTICS:%n");
        System.out.printf("  Total DNS lookups: %,d%n", dnsLookupCount.get());

        if (dnsResolutionEvents.isEmpty()) {
            System.out.println("  No DNS resolution events recorded");
            return;
        }

        // Calculate statistics
        long ipChangeCount = dnsResolutionEvents.stream().filter(DnsResolutionEvent::ipChanged).count();
        double avgLookupTime = dnsResolutionEvents.stream()
                .mapToLong(DnsResolutionEvent::lookupTimeMs).average().orElse(0);
        long maxLookupTime = dnsResolutionEvents.stream()
                .mapToLong(DnsResolutionEvent::lookupTimeMs).max().orElse(0);

        System.out.printf("  IP change events: %d%n", ipChangeCount);
        System.out.printf("  Avg lookup time: %.1f ms | Max: %d ms%n", avgLookupTime, maxLookupTime);

        // Show IP change events
        List<DnsResolutionEvent> ipChanges = dnsResolutionEvents.stream()
                .filter(DnsResolutionEvent::ipChanged)
                .toList();

        if (!ipChanges.isEmpty()) {
            System.out.printf("%n  IP Change Timeline:%n");
            for (int i = 0; i < ipChanges.size(); i++) {
                DnsResolutionEvent event = ipChanges.get(i);
                System.out.printf("    [%d] %s%n", i + 1, event);
            }
        }

        // Show unique IP sets observed
        Map<String, Long> ipSets = dnsResolutionEvents.stream()
                .collect(java.util.stream.Collectors.groupingBy(
                        e -> String.join(",", e.resolvedIps()),
                        java.util.stream.Collectors.counting()));

        System.out.printf("%n  Unique IP sets observed: %d%n", ipSets.size());
        for (Map.Entry<String, Long> entry : ipSets.entrySet()) {
            System.out.printf("    - %s (seen %d times)%n", entry.getKey(), entry.getValue());
        }
    }

    private void printNodeSummary(String node, String op, long total, long errors,
                                   List<DisconnectEvent> disconnects, List<IoEvent> ioErrors) {
        System.out.printf("%n%s NODE (%s operations):%n", node, op);
        System.out.printf("  Total operations: %,d | Successful: %,d | Errors: %,d (%.1f%% error rate)%n",
            total + errors, total, errors, total + errors > 0 ? (errors * 100.0 / (total + errors)) : 0);

        // Disconnect events
        double totalDisconnect = disconnects.stream().mapToDouble(DisconnectEvent::durationSeconds).sum();
        System.out.printf("  Disconnect events: %d | Total downtime: %.2f seconds%n", disconnects.size(), totalDisconnect);
        for (int i = 0; i < disconnects.size(); i++) {
            System.out.printf("    [%d] %s%n", i + 1, disconnects.get(i));
        }

        // Error timeline
        if (!ioErrors.isEmpty()) {
            System.out.printf("%n  Error Timeline (%d errors):%n", ioErrors.size());
            printErrorTimeline(ioErrors);
            System.out.printf("%n  Error Types:%n");
            printErrorTypes(ioErrors);
        }
    }

    private void printErrorTimeline(List<IoEvent> errors) {
        if (errors.isEmpty()) return;

        // Group errors into time buckets (per minute)
        Map<String, Integer> buckets = new LinkedHashMap<>();
        for (IoEvent e : errors) {
            String minute = timeOnly.format(e.timestamp()).substring(0, 5); // HH:mm
            buckets.merge(minute, 1, Integer::sum);
        }

        // Print timeline
        Instant first = errors.get(0).timestamp();
        Instant last = errors.get(errors.size() - 1).timestamp();
        System.out.printf("    First error: %s | Last error: %s%n",
            timeOnly.format(first), timeOnly.format(last));

        System.out.print("    ");
        for (Map.Entry<String, Integer> entry : buckets.entrySet()) {
            System.out.printf("[%s]:%d ", entry.getKey(), entry.getValue());
        }
        System.out.println();
    }

    private void printErrorTypes(List<IoEvent> errors) {
        Map<String, Integer> types = new LinkedHashMap<>();
        for (IoEvent e : errors) {
            types.merge(e.errorType(), 1, Integer::sum);
        }
        for (Map.Entry<String, Integer> entry : types.entrySet()) {
            System.out.printf("    - %s: %d%n", entry.getKey(), entry.getValue());
        }
    }
}
