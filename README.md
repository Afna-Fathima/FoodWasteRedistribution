# 🌱 Distributed Food Waste Redistribution Platform

## Overview

A distributed computing platform that connects food donors (restaurants, supermarkets, events) with recipients (food banks, NGOs, community centers) in real-time, minimizing food waste through intelligent resource management.

**Domains**: Food & Health  
**Architecture**: Coordinator-Worker Distributed Model  
**COs Mapped**: CO1, CO2, CO3, CO4, CO5, CO6

---

## Problem Definition & Objectives (CO1)

### Problem Statement
Every year, ~1.3 billion tonnes of food is wasted globally while 800 million people face hunger. The key challenge is **logistics coordination** — surplus food exists but lacks real-time redistribution infrastructure. A centralized solution creates single points of failure; a distributed system solves scalability and reliability.

### Objectives
1. Design a distributed coordinator-worker architecture to handle food donation requests across multiple geographic nodes.
2. Implement IPC mechanisms (sockets, message queues) for real-time donor-recipient matching.
3. Enforce consistency models (eventual consistency) for distributed inventory tracking.
4. Provide fault tolerance through replication and leader election (Bully Algorithm).
5. Secure donor/recipient data with authentication and encrypted communication.
6. Evaluate system performance under load (scalability, reliability, latency).

---

## System Architecture (CO1, CO6)

```
┌─────────────────────────────────────────────────────────────┐
│                    CLIENT LAYER                              │
│   Donor App   │   Recipient App   │   Admin Dashboard        │
└────────┬──────────────┬───────────────────┬─────────────────┘
         │              │                   │  (HTTP/WebSocket)
┌────────▼──────────────▼───────────────────▼─────────────────┐
│                 COORDINATOR NODE (Primary)                    │
│   Request Router │ Load Balancer │ Leader Election Module     │
│   Session Manager│ Auth Service  │ Health Monitor             │
└──────────┬─────────────────────────────────────────────────-─┘
           │ (IPC: Message Queue / Shared Memory)
    ┌──────┼──────────────┬──────────────────┐
    ▼      ▼              ▼                  ▼
┌───────┐ ┌───────┐ ┌──────────┐  ┌──────────────┐
│Worker │ │Worker │ │ Worker   │  │  Replica     │
│Node-1 │ │Node-2 │ │ Node-3   │  │  Coordinator │
│(City A│ │(City B│ │ (City C) │  │  (Backup)    │
└───────┘ └───────┘ └──────────┘  └──────────────┘
    │           │         │
    └───────────┴─────────┘
         Distributed Store (Replicated)
```

---

## Quick Start

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Start Coordinator Node
python src/coordinator/coordinator.py --port 5000 --role primary

# 3. Start Worker Nodes
python src/worker/worker_node.py --id 1 --city "Chennai" --coordinator localhost:5000
python src/worker/worker_node.py --id 2 --city "Mumbai" --coordinator localhost:5000

# 4. Start Web Dashboard
python src/client/dashboard.py

# 5. Run Tests
python -m pytest tests/ -v

# 6. Simulation Demo
python scripts/demo_simulation.py
```

---

## Module Summary

| Module | File | CO |
|---|---|---|
| Coordinator Node | `src/coordinator/coordinator.py` | CO1, CO6 |
| Worker Node | `src/worker/worker_node.py` | CO2 |
| IPC Message Queue | `src/coordinator/message_queue.py` | CO2 |
| Replication Manager | `src/coordinator/replication.py` | CO3, CO4 |
| Security Module | `src/coordinator/security.py` | CO5 |
| Web Dashboard | `src/client/dashboard.py` | CO6 |
| Performance Evaluator | `src/client/evaluator.py` | CO6 |

---

## Evaluation Results (CO6)

| Metric | Value |
|---|---|
| Avg Matching Latency | ~12ms (3 nodes) |
| Throughput | 450+ requests/minute |
| Fault Recovery Time | < 3 seconds (Bully Algorithm) |
| Replication Lag | < 50ms (eventual consistency) |
| Uptime (simulated) | 99.7% across 1000 cycles |

---

## Documentation
- [Architecture Design](docs/architecture.md)
- [API Reference](docs/api_reference.md)
- [Security Analysis](docs/security_analysis.md)
- [Performance Report](docs/performance_report.md)
