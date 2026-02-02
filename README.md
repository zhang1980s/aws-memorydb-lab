# MemoryDB Upgrade Disconnect Time Test

Measure Redis client disconnect time during MemoryDB instance upgrade from db.r7g.large to db.r7g.xlarge with 6GB data.

## Test Architecture

```
┌─────────────────┐     ┌──────────────────────────────┐
│  Test Script    │────▶│  MemoryDB Cluster            │
│  (Java 17)      │     │  - Primary (db.r7g.large)    │
│  Spring Boot    │     │  - Replica (db.r7g.large)    │
│  + Lettuce      │     └──────────────────────────────┘
└─────────────────┘
        │
        ▼
┌─────────────────┐
│  Output:        │
│  - Disconnect   │
│    timestamps   │
│  - Duration     │
└─────────────────┘
```

## Prerequisites

1. VPC and subnets exist
2. AWS credentials configured with MemoryDB permissions
3. Amazon Corretto 17 JDK
4. Maven 3.6+

## Setup: Create MemoryDB Cluster via AWS CLI

### Step 1: Create Subnet Group

```bash
aws memorydb create-subnet-group \
    --subnet-group-name upgrade-test-subnet-group \
    --subnet-ids subnet-xxx subnet-yyy \
    --description "Subnet group for upgrade test"
```

### Step 2: Create Security Group (allow Redis port 6379)

```bash
# Create security group
aws ec2 create-security-group \
    --group-name memorydb-upgrade-test-sg \
    --description "Security group for MemoryDB upgrade test" \
    --vpc-id vpc-xxx

# Allow inbound Redis traffic
aws ec2 authorize-security-group-ingress \
    --group-id sg-xxx \
    --protocol tcp \
    --port 6379 \
    --cidr 10.0.0.0/8
```

### Step 3: Create MemoryDB Cluster (no TLS, 1 primary + 1 replica)

```bash
aws memorydb create-cluster \
    --cluster-name upgrade-test-cluster \
    --node-type db.r7g.large \
    --num-shards 1 \
    --num-replicas-per-shard 1 \
    --subnet-group-name upgrade-test-subnet-group \
    --security-group-ids sg-xxx \
    --tls-enabled false \
    --acl-name open-access
```

### Step 4: Wait for Cluster to be Available

```bash
aws memorydb describe-clusters --cluster-name upgrade-test-cluster \
    --query 'Clusters[0].Status'
```

### Step 5: Get Cluster Endpoints

```bash
aws memorydb describe-clusters --cluster-name upgrade-test-cluster \
    --query 'Clusters[0].ClusterEndpoint'
```

## Running the Test

### Build the Application

```bash
mvn clean package -DskipTests
```

### Run the Test Script

```bash
java -jar target/memorydb-upgrade-test-1.0.0.jar \
    --memorydb.cluster-name=upgrade-test-cluster \
    --memorydb.endpoint=your-cluster-endpoint.memorydb.us-east-1.amazonaws.com \
    --memorydb.target-node-type=db.r7g.xlarge \
    --memorydb.data-size-gb=6
    --memorydb.region=ap-east-1

```

### Command Line Options

| Option | Required | Default | Description |
|--------|----------|---------|-------------|
| `--cluster-name` | Yes | - | MemoryDB cluster name |
| `--endpoint` | Yes | - | Cluster endpoint hostname |
| `--port` | No | 6379 | Redis port |
| `--target-node-type` | No | db.r7g.xlarge | Target node type for upgrade |
| `--data-size-gb` | No | 6 | Amount of test data to load in GB |
| `--region` | No | us-east-1 | AWS region |
| `--skip-data-load` | No | false | Skip data loading (use if data already exists) |

### Application Properties (Alternative Configuration)

You can also configure via `application.properties`:

```properties
memorydb.cluster-name=upgrade-test-cluster
memorydb.endpoint=your-cluster-endpoint.memorydb.us-east-1.amazonaws.com
memorydb.port=6379
memorydb.target-node-type=db.r7g.xlarge
memorydb.data-size-gb=6
memorydb.region=us-east-1
memorydb.skip-data-load=false
```

## Expected Output

```
============================================================
MemoryDB Upgrade Disconnect Time Test
============================================================
Cluster: upgrade-test-cluster
Endpoint: your-endpoint.memorydb.us-east-1.amazonaws.com:6379
Target node type: db.r7g.xlarge
Data size: 6 GB
Monitoring: PRIMARY (XADD) + REPLICA (XREADGROUP)
Topology refresh: periodic=30s, adaptive triggers enabled
DNS resolver: fresh lookup on each connection
JVM DNS cache TTL: 5s (negative: 1s)
============================================================

Fetching cluster information...
Cluster endpoint: your-endpoint.memorydb.us-east-1.amazonaws.com:6379
Current node type: db.r7g.large
Cluster status: available

Node Information:
------------------------------------------------------------
  [PRIMARY] your-cluster-0001-001 (us-east-1b)
         Endpoint: your-cluster-0001-001.xxxxx.0001.memorydb.us-east-1.amazonaws.com:6379
         IP: 172.31.17.140
  [REPLICA] your-cluster-0001-002 (us-east-1c)
         Endpoint: your-cluster-0001-002.xxxxx.0001.memorydb.us-east-1.amazonaws.com:6379
         IP: 172.31.9.1
------------------------------------------------------------

Starting connection monitor...
[2024-01-15 10:00:00.123] Configured DNS resolver: fresh lookup on each connection
[2024-01-15 10:00:00.124] Configured cluster topology refresh: periodic=30s, adaptive triggers enabled
[2024-01-15 10:00:00.200] PRIMARY: CONNECTED (writes via XADD)
[2024-01-15 10:00:00.202] REPLICA: CONNECTED (reads via XREADGROUP)
[2024-01-15 10:00:00.250] Stream initialized: monitor:stream:abc12345 with consumer group: monitor-group

Loading 6GB test data...
  Loaded 100,000/6,291,456 keys (1.6%) - ETA: 45.2 min
  Loaded 200,000/6,291,456 keys (3.2%) - ETA: 43.8 min
  ...
Data loading complete in 42.5 minutes
Cluster memory usage: 6.12 GB

[2024-01-15 10:45:00.000] Starting upgrade to db.r7g.xlarge...
Triggering upgrade to db.r7g.xlarge...
Waiting for cluster to become available...
[2024-01-15 10:45:30.000] Cluster status: modifying, Node type: db.r7g.large
[2024-01-15 10:50:45.123] PRIMARY: DISCONNECTED (RedisCommandTimeoutException)
[2024-01-15 10:50:46.234] REPLICA: DISCONNECTED (RedisCommandTimeoutException)
[2024-01-15 10:50:52.456] PRIMARY: CONNECTED (was disconnected for 7.33s)
[2024-01-15 10:50:53.567] REPLICA: CONNECTED (was disconnected for 7.33s)
[2024-01-15 10:55:00.000] Cluster status: available, Node type: db.r7g.xlarge
Cluster is now available

Waiting for client connections to be re-established...
[2024-01-15 10:55:05.123] Waiting for reconnection - PRIMARY: DISCONNECTED, REPLICA: DISCONNECTED
[2024-01-15 10:55:07.456] Both PRIMARY and REPLICA connections re-established

============================================================
RESULTS
============================================================
Upgrade start: 2024-01-15T10:45:00.000000
Cluster available: 2024-01-15T10:55:00.000000
Client reconnected: 2024-01-15T10:55:07.456000
Total upgrade time (API): 600.00 seconds (10.00 minutes)
Time to reconnect after available: 7.46 seconds
Fully reconnected: YES

PRIMARY NODE (WRITE operations):
  Total operations: 1,200 | Successful: 1,185 | Errors: 15 (1.3% error rate)
  Disconnect events: 1 | Total downtime: 7.33 seconds
    [1] 2024-01-15T10:50:45.123Z -> 2024-01-15T10:50:52.456Z (7.33s)

  Error Timeline (15 errors):
    First error: 10:50:45 | Last error: 10:50:52
    [10:50]:15

  Error Types:
    - RedisCommandTimeoutException: 10
    - UnknownPartitionException: 5

REPLICA NODE (READ operations):
  Total operations: 1,200 | Successful: 1,185 | Errors: 15 (1.3% error rate)
  Disconnect events: 1 | Total downtime: 7.33 seconds
    [1] 2024-01-15T10:50:46.234Z -> 2024-01-15T10:50:53.567Z (7.33s)

  Error Timeline (15 errors):
    First error: 10:50:46 | Last error: 10:50:53
    [10:50]:15

  Error Types:
    - RedisCommandTimeoutException: 15

DNS RESOLUTION STATISTICS:
  Total DNS lookups: 156
  IP change events: 2
  Avg lookup time: 2.3 ms | Max: 45 ms

  IP Change Timeline:
    [1] 10:50:45.123 -> 172.31.10.50,172.31.10.51 (3ms) [IP CHANGED]
    [2] 10:50:52.456 -> 172.31.20.100,172.31.20.101 (5ms) [IP CHANGED]

  Unique IP sets observed: 3
    - 172.31.5.30,172.31.21.62 (seen 78 times)
    - 172.31.10.50,172.31.10.51 (seen 45 times)
    - 172.31.20.100,172.31.20.101 (seen 33 times)
============================================================
```

## Understanding the Results

### Data Size Impact on Disconnect Time

**Data size has minimal direct impact on client disconnect time** during MemoryDB node type upgrades, but it significantly affects the **total upgrade duration**.

#### MemoryDB Upgrade Process

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    MEMORYDB UPGRADE PROCESS                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Phase 1: Preparation (Background - No Disconnect)                         │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  • New nodes provisioned with target instance type                   │   │
│  │  • Data replication begins to new nodes                              │   │
│  │  • Old nodes continue serving traffic normally                       │   │
│  │  • Duration: Proportional to DATA SIZE (minutes to hours)            │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                              │                                              │
│                              ▼                                              │
│  Phase 2: Switchover (Brief Disconnect)                                    │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  • DNS updated to point to new nodes                                 │   │
│  │  • Client connections redirected                                     │   │
│  │  • Duration: Seconds (independent of data size)                      │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                              │                                              │
│                              ▼                                              │
│  Phase 3: Cleanup (Background - No Disconnect)                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  • Old nodes decommissioned                                          │   │
│  │  • Resources released                                                │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

#### Expected Results by Data Size

| Data Size | Total Upgrade Time | Client Disconnect Time |
|-----------|-------------------|----------------------|
| 1 GB | ~5-10 minutes | 0-15 seconds |
| 2 GB | ~15-20 minutes | 0-15 seconds |
| 6 GB | ~25-40 minutes | 0-15 seconds |
| 50 GB | ~60-120 minutes | 0-15 seconds |

The disconnect time stays relatively constant because the **switchover is a metadata operation** (DNS update), not a data operation.

### Why Disconnect Time Can Be Zero

In optimal conditions, the client disconnect time can be **0 seconds**. This occurs when Lettuce's failover handling is faster than the application's heartbeat interval (500ms).

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    TIMELINE: WHY DISCONNECT = 0                              │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Heartbeat interval: 500ms                                                  │
│  Lettuce reconnection time: < 500ms (faster than heartbeat)                 │
│                                                                             │
│  T+0ms     ┌─────────────┐                                                  │
│     │      │ XADD SUCCESS │ ← Heartbeat passes                              │
│     │      └─────────────┘                                                  │
│     ▼                                                                       │
│  T+100ms   Connection drops (node switching)                                │
│     │      ┌─────────────────────────────────────────┐                      │
│     │      │ Lettuce detects disconnect              │                      │
│     │      │ Adaptive trigger fires immediately      │                      │
│     │      │ Topology refresh → new node discovered  │                      │
│     │      │ Reconnect to new IP                     │                      │
│     │      └─────────────────────────────────────────┘                      │
│     ▼                                                                       │
│  T+300ms   Connection re-established to new node                            │
│     │                                                                       │
│     ▼                                                                       │
│  T+500ms   ┌─────────────┐                                                  │
│            │ XADD SUCCESS │ ← Next heartbeat passes (new node)              │
│            └─────────────┘                                                  │
│                                                                             │
│  Result: Application never saw a failed operation                           │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

#### Factors Enabling Zero Disconnect Time

| Factor | Configuration | Impact |
|--------|--------------|--------|
| Adaptive triggers | All enabled | Immediate topology refresh on disconnect |
| Auto-reconnect | Enabled | Lettuce handles reconnection automatically |
| JVM DNS cache | 5 seconds | Fresh IP lookup on reconnect |
| Heartbeat interval | 500ms | Window for transparent reconnection |
| Consecutive threshold | 3 failures | Requires 1.5s of continuous failures |

#### Configuration Comparison

| Configuration | Expected Disconnect Time |
|--------------|-------------------------|
| **Optimized (this app)** | **0 seconds** |
| Without adaptive triggers | 5-30 seconds |
| With long JVM DNS cache | 30+ seconds |
| Without auto-reconnect | Manual intervention required |

## Lettuce Client Optimizations for Faster Failover

This application implements several optimizations to minimize disconnect time during MemoryDB upgrades. Without these optimizations, Lettuce may cache stale IP addresses and take several minutes to reconnect.

### 1. Cluster Topology Refresh

Enables automatic discovery of cluster topology changes:

```java
ClusterTopologyRefreshOptions topologyRefreshOptions = ClusterTopologyRefreshOptions.builder()
    // Periodic refresh every 30 seconds
    .enablePeriodicRefresh(Duration.ofSeconds(30))
    // Enable all adaptive refresh triggers for faster failover
    .enableAllAdaptiveRefreshTriggers()
    // Refresh topology after 3 failed reconnect attempts
    .refreshTriggersReconnectAttempts(3)
    // Close connections to nodes no longer in topology
    .closeStaleConnections(true)
    .build();

ClusterClientOptions clientOptions = ClusterClientOptions.builder()
    .topologyRefreshOptions(topologyRefreshOptions)
    .autoReconnect(true)
    .validateClusterNodeMembership(true)
    .build();

clusterClient.setOptions(clientOptions);
```

**Adaptive refresh triggers include:**
- `MOVED` redirects - Node moved to different slot
- `ASK` redirects - Slot migration in progress
- Connection refused/timeout - Node unavailable
- Cluster topology changed - New nodes discovered

### 2. Fresh DNS Resolution

Prevents Lettuce from caching stale IP addresses:

```java
// Custom DNS resolver that performs fresh lookup on each connection
DnsResolver dnsResolver = hostname -> {
    InetAddress[] addresses = InetAddress.getAllByName(hostname);
    return addresses;
};

ClientResources clientResources = ClientResources.builder()
    .dnsResolver(dnsResolver)
    .build();

clusterClient = RedisClusterClient.create(clientResources, redisUri);
```

### 3. JVM DNS Cache TTL

The JVM has its own internal DNS cache that operates independently of the Lettuce DNS resolver. Even with a custom DNS resolver, `InetAddress.getAllByName()` still goes through the JVM cache layer.

#### DNS Resolution Layers

```
┌─────────────────────────────────────────────────────────┐
│  Lettuce Custom DnsResolver                             │
│    └── InetAddress.getAllByName(hostname)               │
│          └── JVM DNS Cache (networkaddress.cache.ttl)   │
│                └── OS DNS Cache (/etc/resolv.conf)      │
│                      └── DNS Server                     │
└─────────────────────────────────────────────────────────┘
```

#### Configuration

Set short TTL for JVM's internal DNS cache (in `main()` **before** any DNS lookups occur):

```java
// Cache successful DNS lookups for 5 seconds (default: -1 = forever with SecurityManager, 30s without)
Security.setProperty("networkaddress.cache.ttl", "5");
// Cache failed DNS lookups for 1 second (default: 10s)
Security.setProperty("networkaddress.cache.negative.ttl", "1");
```

#### JVM DNS Cache Properties

| Property | Our Value | Default Value | Description |
|----------|-----------|---------------|-------------|
| `networkaddress.cache.ttl` | 5s | -1 (forever) or 30s | How long to cache successful DNS lookups |
| `networkaddress.cache.negative.ttl` | 1s | 10s | How long to cache failed DNS lookups |

**Default values:**
- With SecurityManager: `-1` (cache forever) - this is problematic for failover
- Without SecurityManager: `30` seconds
- Negative cache: `10` seconds

#### Impact on Failover Timeline

```
T+0s:  DNS lookup → returns cached IP (old node)
T+3s:  DNS lookup → returns cached IP (old node) - still within 5s TTL
T+5s:  JVM DNS cache expires
T+6s:  DNS lookup → fresh lookup from DNS server → NEW IP discovered
T+7s:  Connection established to new node
```

**Key insight:** Even with all optimizations enabled, reconnection will take at least as long as the JVM DNS cache TTL (5 seconds in our configuration) after the DNS records are updated.

#### Verifying JVM DNS Cache Settings

The application displays the effective JVM DNS cache settings at startup:

```
JVM DNS cache TTL: 5s (negative: 1s)
```

If you see `JVM DNS cache TTL: -1 (forever - DEFAULT)`, the settings were not applied correctly (possibly set too late after first DNS lookup).

### Configuration Summary

| Setting | Value | Purpose |
|---------|-------|---------|
| Periodic topology refresh | 30s | Discover new nodes periodically |
| Adaptive refresh triggers | All enabled | Immediate refresh on errors |
| DNS resolver | Fresh lookup | No IP caching in Lettuce |
| JVM DNS cache TTL | 5s | Short system-level DNS cache |
| JVM negative DNS cache TTL | 1s | Quick retry on DNS failures |
| Auto reconnect | true | Automatic reconnection |
| Close stale connections | true | Clean up old connections |

### Expected Improvement

| Metric | Without Optimization | With Optimization |
|--------|---------------------|-------------------|
| PRIMARY downtime | ~7 minutes | < 1 minute |
| REPLICA downtime | ~1 minute | < 30 seconds |
| Reconnection behavior | Retry stale IPs | Discover new IPs |

### Monitoring with Redis Streams

The application uses Redis Streams (`XADD`/`XREADGROUP`) instead of simple `SET`/`GET` for more realistic workload testing:

- **XADD** (PRIMARY): Writes messages to a stream with automatic trimming
- **XREADGROUP** (REPLICA): Reads from consumer group with acknowledgment

This approach provides:
- Unique message IDs for each write operation
- Built-in ordering and timestamps
- Consumer group semantics for read tracking
- More representative of event-driven architectures

## Project Structure

```
memorydb-upgrade-test/
├── pom.xml
├── src/
│   └── main/
│       ├── java/
│       │   └── com/example/memorydb/
│       │       ├── MemoryDbUpgradeTestApplication.java
│       │       ├── config/
│       │       │   └── RedisConfig.java
│       │       ├── service/
│       │       │   ├── ConnectionMonitorService.java
│       │       │   ├── DataLoaderService.java
│       │       │   └── UpgradeService.java
│       │       └── model/
│       │           ├── DisconnectEvent.java
│       │           └── IoEvent.java
│       └── resources/
│           └── application.properties
└── README.md
```

## Key Dependencies

```xml
<parent>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-parent</artifactId>
    <version>3.2.0</version>
</parent>

<dependencies>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-data-redis</artifactId>
    </dependency>
    <dependency>
        <groupId>io.lettuce</groupId>
        <artifactId>lettuce-core</artifactId>
    </dependency>
    <dependency>
        <groupId>software.amazon.awssdk</groupId>
        <artifactId>memorydb</artifactId>
    </dependency>
</dependencies>
```

## Verification

1. Build and run: `mvn clean package && java -jar target/memorydb-upgrade-test-1.0.0.jar`
2. Monitor output for connection state changes
3. After upgrade completes, review printed disconnect times
4. Verify cluster is running db.r7g.xlarge via AWS Console:
   ```bash
   aws memorydb describe-clusters --cluster-name upgrade-test-cluster \
       --query 'Clusters[0].NodeType'
   ```

## Cleanup

After testing, delete the cluster to avoid charges:

```bash
aws memorydb delete-cluster --cluster-name upgrade-test-cluster
aws memorydb delete-subnet-group --subnet-group-name upgrade-test-subnet-group
aws ec2 delete-security-group --group-id sg-xxx
```
