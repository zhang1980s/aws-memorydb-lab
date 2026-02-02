# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Purpose

Java/Spring Boot application to measure Redis client disconnect time during AWS MemoryDB instance upgrades (e.g., db.r7g.large to db.r7g.xlarge with 6GB data loaded).

## Build & Run Commands

```bash
# Build
mvn clean package -DskipTests

# Run test (requires cluster endpoint)
java -jar target/memorydb-upgrade-test-1.0.0.jar \
    --cluster-name=upgrade-test-cluster \
    --endpoint=your-cluster-endpoint.memorydb.us-east-1.amazonaws.com \
    --target-node-type=db.r7g.xlarge \
    --data-size-gb=6
```

## Architecture

- **Framework**: Spring Boot 3.2.0 with Java 17 (Amazon Corretto)
- **Redis Client**: Lettuce (spring-boot-starter-data-redis)
- **AWS SDK**: software.amazon.awssdk:memorydb for triggering upgrades and monitoring cluster status

### Core Services

- `ConnectionMonitorService`: Maintains two separate connections to monitor PRIMARY (writes via SET) and REPLICA (reads via GET) nodes independently
- `DataLoaderService`: Loads test data into cluster before upgrade
- `UpgradeService`: Triggers MemoryDB node type upgrade via AWS SDK and waits for completion

### Data Flow

1. Connect to MemoryDB cluster via Lettuce (two connections: UPSTREAM for writes, REPLICA_PREFERRED for reads)
2. Load specified GB of test data
3. Start monitoring threads (500ms interval for both primary and replica)
4. Trigger node type upgrade via AWS SDK
5. Monitor connection state during upgrade, recording disconnect events separately for primary/replica
6. Report total disconnect duration for each node type when upgrade completes

### DNS Resolution During Failover

The application uses a multi-layer approach to handle DNS changes during MemoryDB upgrades:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         NORMAL OPERATION                                     │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌──────────────┐    DNS Query     ┌──────────────┐    TCP Connect         │
│  │ Application  │ ───────────────► │  DNS Server  │ ──────────────►        │
│  │   (Lettuce)  │                  │              │                        │
│  └──────────────┘                  └──────────────┘                        │
│         │                                │                                  │
│         │  cluster.memorydb.amazonaws.com:6379                             │
│         │                                │                                  │
│         ▼                                ▼                                  │
│  ┌──────────────┐                 ┌──────────────┐                         │
│  │ JVM DNS Cache│                 │   Resolved   │                         │
│  │  TTL = 5s    │                 │  IP: 10.0.1.5│                         │
│  └──────────────┘                 └──────────────┘                         │
│                                          │                                  │
│                                          ▼                                  │
│                                   ┌──────────────┐                         │
│                                   │   PRIMARY    │                         │
│                                   │  Node (old)  │                         │
│                                   │  10.0.1.5    │                         │
│                                   └──────────────┘                         │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│                      DURING MEMORYDB UPGRADE                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Timeline:                                                                  │
│  ─────────────────────────────────────────────────────────────────────────  │
│                                                                             │
│  T+0s     Upgrade triggered via AWS SDK                                    │
│     │                                                                       │
│     ▼                                                                       │
│  T+Xs     Old primary node starts draining                                 │
│     │     ┌─────────────────────────────────────────────┐                  │
│     │     │  Connection fails → Adaptive trigger fires   │                  │
│     │     │  → Immediate topology refresh (not 30s wait) │                  │
│     │     └─────────────────────────────────────────────┘                  │
│     ▼                                                                       │
│  T+Ys     DNS updated to point to new primary                              │
│     │     ┌─────────────────────────────────────────────┐                  │
│     │     │  Old IP: 10.0.1.5  →  New IP: 10.0.2.10     │                  │
│     │     └─────────────────────────────────────────────┘                  │
│     ▼                                                                       │
│  T+Zs     Application reconnects to new primary                            │
│           ┌─────────────────────────────────────────────┐                  │
│           │  Custom DNS resolver detects IP change      │                  │
│           │  Fresh lookup bypasses stale cache          │                  │
│           └─────────────────────────────────────────────┘                  │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│                    THREE-LAYER DETECTION ARCHITECTURE                        │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Layer 1: Lettuce Client (Automatic)                                       │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  • Periodic topology refresh: every 30 seconds                       │   │
│  │  • Adaptive triggers: immediate refresh on connection failure        │   │
│  │  • Auto-reconnect: automatically attempts reconnection               │   │
│  │  • Close stale connections: cleans up dead connections               │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                              │                                              │
│                              ▼                                              │
│  Layer 2: Custom DNS Resolver (ConnectionMonitorService)                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  • Fresh DNS lookup on each connection attempt                       │   │
│  │  • Tracks IP changes per hostname                                    │   │
│  │  • Logs [IP CHANGED] events when DNS results differ                  │   │
│  │  • JVM DNS cache TTL: 5 seconds (negative: 1 second)                 │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                              │                                              │
│                              ▼                                              │
│  Layer 3: Application Heartbeat (500ms interval)                           │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  • PRIMARY: XADD write test every 500ms                              │   │
│  │  • REPLICA: XREADGROUP read test every 500ms                         │   │
│  │  • Disconnect confirmed after 3 consecutive failures                 │   │
│  │  • Reconnect confirmed after 3 consecutive successes                 │   │
│  │  • Records exact timestamps for disconnect duration calculation      │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│                         KEY CONFIGURATION VALUES                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  DNS Settings:                                                              │
│  ├── JVM DNS cache TTL ────────────────── 5 seconds                        │
│  ├── JVM negative cache TTL ───────────── 1 second                         │
│  └── Fresh lookup on reconnect ────────── enabled (custom resolver)        │
│                                                                             │
│  Topology Refresh:                                                          │
│  ├── Periodic refresh interval ────────── 30 seconds                       │
│  ├── Adaptive triggers ────────────────── all enabled                      │
│  ├── Reconnect attempts before refresh ── 3 attempts                       │
│  └── Close stale connections ──────────── enabled                          │
│                                                                             │
│  Connection Settings:                                                       │
│  ├── Socket connect timeout ───────────── 10 seconds                       │
│  ├── Command timeout ──────────────────── 30 seconds                       │
│  ├── Keep-alive ───────────────────────── enabled                          │
│  └── Auto-reconnect ───────────────────── enabled                          │
│                                                                             │
│  Application Monitoring:                                                    │
│  ├── Heartbeat interval ───────────────── 500ms                            │
│  └── Consecutive threshold ────────────── 3 (failures/successes)           │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Data Size Impact on Disconnect Time

**Data size has minimal direct impact on client disconnect time** during MemoryDB node type upgrades, but it significantly affects the **total upgrade duration**.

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

┌─────────────────────────────────────────────────────────────────────────────┐
│              FACTORS AFFECTING CLIENT DISCONNECT DURATION                    │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  AWS Infrastructure Side:                                                   │
│  ├── DNS propagation delay ──────────────── ~1-5 seconds                   │
│  ├── New node readiness ─────────────────── ~1-3 seconds                   │
│  └── Load balancer/endpoint update ──────── ~1-2 seconds                   │
│                                                                             │
│  Client Side (Your Application):                                            │
│  ├── JVM DNS cache TTL ──────────────────── 5 seconds (configured)         │
│  ├── Topology refresh trigger ───────────── Immediate (adaptive)           │
│  ├── Connection timeout ─────────────────── 10 seconds                     │
│  ├── Heartbeat detection (3 × 500ms) ────── 1.5 seconds                    │
│  └── TCP connection establishment ───────── ~100-500ms                     │
│                                                                             │
│  NOT Significant Factors:                                                   │
│  ├── Data size ──────────────────────────── Minimal impact                 │
│  ├── Number of keys ─────────────────────── Minimal impact                 │
│  └── Key size distribution ──────────────── Minimal impact                 │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Expected Results by Data Size:**

| Data Size | Total Upgrade Time | Client Disconnect Time |
|-----------|-------------------|----------------------|
| 1 GB | ~5-10 minutes | 0-15 seconds |
| 2 GB | ~15-20 minutes | 0-15 seconds |
| 6 GB | ~25-40 minutes | 0-15 seconds |
| 50 GB | ~60-120 minutes | 0-15 seconds |

### Test Result Analysis: Zero Disconnect Time

In optimal conditions, the client disconnect time can be **0 seconds**. This occurs when Lettuce's failover handling is faster than the application's heartbeat interval.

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

**Factors enabling zero disconnect time:**

| Factor | Configuration | Impact |
|--------|--------------|--------|
| Adaptive triggers | All enabled | Immediate topology refresh on disconnect |
| Auto-reconnect | Enabled | Lettuce handles reconnection automatically |
| JVM DNS cache | 5 seconds | Fresh IP lookup on reconnect |
| Heartbeat interval | 500ms | Window for transparent reconnection |
| Consecutive threshold | 3 failures | Requires 1.5s of failures to register |

## AWS Prerequisites

- MemoryDB cluster with TLS disabled (`--tls-enabled false`)
- Security group allowing port 6379
- IAM permissions for MemoryDB operations
