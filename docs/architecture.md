# Architecture Design

## System Overview

The **Distributed Food Waste Redistribution Platform** uses a **Coordinator-Worker** distributed model where:

- A **Primary Coordinator** manages routing, authentication, health monitoring, and replication.
- Multiple **Worker Nodes** handle region-specific donation matching with priority queues and multi-threading.
- A **Backup Coordinator** provides fault tolerance via leader election.

---

## Distributed System Architecture

### Component Breakdown

| Component | Role | Technology |
|---|---|---|
| Coordinator Node | Central orchestrator, router, load balancer | Python threads, sockets |
| Worker Nodes | City-level donation matchers | Priority queues, semaphores |
| Message Queue | IPC between coordinator and workers | Bounded FIFO + priority |
| Replication Manager | State sync, consistency, WAL | Write-ahead log, anti-entropy |
| Security Module | Auth, RBAC, encryption | HMAC-SHA256, PBKDF2 |
| Web Dashboard | Monitoring and donor interface | Flask, WebSocket |

---

## IPC Mechanisms (CO2)

### 1. Message Queue (Primary IPC)
- **Type**: Bounded FIFO with priority levels
- **Pattern**: Producer-Consumer with condition variables
- **Used for**: Coordinator → Worker task dispatch
- **Blocking**: Enqueue blocks if full; dequeue blocks if empty

### 2. Shared Memory Store
- **Type**: Dictionary protected by ReentrantLock
- **Used for**: Co-located process state sharing (worker local state)
- **Synchronization**: Read-write lock pattern

### 3. Socket Communication (Simulated)
- **Type**: TCP sockets (simulated in demo; real in production)
- **Used for**: Heartbeat pings, match notifications, election messages

---

## Synchronization Mechanisms (CO2)

| Mechanism | Location | Purpose |
|---|---|---|
| `threading.Lock` | Worker heap, coordinator workers dict | Mutual exclusion on shared state |
| `threading.Condition` | Message queue, donation heap | Blocking wait / notify |
| `threading.Semaphore` | Worker matcher threads | Limit concurrent matching (4 threads) |
| `threading.Barrier` | Worker thread pool | Synchronized batch checkpoints |
| `threading.RLock` | Replication state, security user store | Re-entrant critical sections |
| `threading.Event` | Throughput benchmark | Stop signal for benchmark threads |

---

## Consistency Model (CO3)

### Eventual Consistency (Default)
1. Write committed to local WAL → acknowledgement returned immediately
2. Async propagation thread sends WAL entries to all replicas (50ms interval)
3. Replicas apply entries in sequence order
4. Anti-entropy thread runs every 30s to detect and repair divergence

### Strong Consistency (Optional)
- Coordinator blocks until majority of replicas (quorum) acknowledge the write
- Configurable via `ConsistencyModel.STRONG`
- Higher latency but stronger guarantees

---

## Fault Tolerance (CO4)

### Bully Algorithm — Leader Election
1. A node detects coordinator failure (heartbeat timeout > 15s)
2. It sends `ELECTION` messages to all nodes with higher ID
3. If no response → declares itself leader, broadcasts `COORDINATOR`
4. If a higher node responds with `OK` → steps back, waits for `COORDINATOR`
5. Winner becomes primary coordinator

### Worker Failure Recovery
1. Health monitor detects heartbeat timeout (>15s)
2. Worker marked `failed`
3. Background thread reassigns all orphaned donations to active workers
4. Replication ensures state is preserved

### Write-Ahead Log (WAL)
- All writes logged before state update
- On crash recovery: replay WAL from last committed sequence number
- Guarantees durability

---

## Deployment Diagram

```
Internet / Client Apps
        |
    [Load Balancer]
    /      |      \
[Web]  [API GW]  [WebSocket]
         |
  [Primary Coordinator :5000]
    |      |      |
[Worker] [Worker] [Worker]
City A    City B   City C
:6001     :6002    :6003
         |
  [Backup Coordinator :5001]
         |
   [Replicated Store]
```

---

## Design Justifications

1. **Why Coordinator-Worker?** Centralizes routing logic, simplifies load balancing, allows horizontal scaling of workers without coordinator changes.

2. **Why Eventual Consistency?** Food redistribution is a best-effort domain; strict consistency would add latency without meaningful benefit. Eventual consistency gives sub-50ms writes.

3. **Why Bully Algorithm?** Simple to implement, deterministic outcome, works with odd or even node counts. Trade-off: O(n²) messages in worst case.

4. **Why Priority Queue in Workers?** Donations expiring sooner have higher urgency — heap ensures O(log n) insertion and O(1) access to most urgent task.
