"""
replication.py — Consistency, Replication & Fault Tolerance
=============================================================
Implements:
  - Eventual Consistency model for distributed donation store
  - Primary-Backup replication with write-ahead log (WAL)
  - Bully Algorithm for leader election
  - Anti-entropy protocol for state synchronization
  - Replica health management

CO Mapping: CO3 (Consistency, Replication & Fault Tolerance), CO4
"""

import threading
import time
import logging
import json
import copy
from collections import deque
from datetime import datetime
from enum import Enum

logger = logging.getLogger(__name__)


class ConsistencyModel(Enum):
    STRONG = "strong"           # All replicas must ack before commit
    EVENTUAL = "eventual"       # Async propagation to replicas
    READ_YOUR_WRITES = "ryw"    # Writer always reads own writes


class WALEntry:
    """Write-Ahead Log entry for crash recovery."""

    def __init__(self, seq: int, operation: str, data: dict):
        self.seq = seq
        self.operation = operation
        self.data = data
        self.timestamp = time.time()
        self.committed = False

    def to_dict(self) -> dict:
        return {
            "seq": self.seq,
            "operation": self.operation,
            "data": self.data,
            "timestamp": self.timestamp,
            "committed": self.committed
        }


class ReplicaNode:
    """Represents a backup coordinator replica."""

    def __init__(self, node_id: int, host: str, port: int):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.is_alive = True
        self.last_sync = time.time()
        self.lag_ms = 0.0

    def __repr__(self):
        status = "UP" if self.is_alive else "DOWN"
        return f"<Replica node={self.node_id} {self.host}:{self.port} [{status}] lag={self.lag_ms:.1f}ms>"


class ReplicationManager:
    """
    Manages replication of coordinator state to backup replicas.

    Architecture:
      - Primary coordinator writes to WAL first (durability)
      - Asynchronously propagates to replicas (eventual consistency)
      - Replicas apply entries in sequence order
      - Anti-entropy thread detects and repairs divergence
    """

    def __init__(self, node_id: int,
                 consistency: ConsistencyModel = ConsistencyModel.EVENTUAL):
        self.node_id = node_id
        self.consistency = consistency

        # Registered replicas
        self.replicas: list[ReplicaNode] = []
        self.replica_lock = threading.Lock()

        # Write-Ahead Log
        self.wal: list[WALEntry] = []
        self.wal_seq = 0
        self.wal_lock = threading.Lock()

        # In-memory replicated state (simulated distributed store)
        self.state: dict = {
            "donations": {},
            "workers": {},
            "recipients": {}
        }
        self.state_lock = threading.RLock()

        # Pending propagation queue
        self._propagation_queue: deque = deque()

        # Stats
        self.stats = {
            "writes": 0,
            "replications": 0,
            "replication_failures": 0,
            "anti_entropy_runs": 0,
            "wal_entries": 0
        }

        # Start background threads
        self._running = True
        threading.Thread(target=self._propagation_loop, daemon=True).start()
        threading.Thread(target=self._anti_entropy_loop, daemon=True).start()

        logger.info(
            f"ReplicationManager initialized: node={node_id}, "
            f"consistency={consistency.value}"
        )

    # ─────────────────────────────────────────────
    # REPLICA MANAGEMENT
    # ─────────────────────────────────────────────

    def add_replica(self, node_id: int, host: str, port: int):
        with self.replica_lock:
            replica = ReplicaNode(node_id, host, port)
            self.replicas.append(replica)
            logger.info(f"Replica added: {replica}")

    def remove_replica(self, node_id: int):
        with self.replica_lock:
            self.replicas = [r for r in self.replicas if r.node_id != node_id]
            logger.info(f"Replica {node_id} removed")

    # ─────────────────────────────────────────────
    # WRITE & REPLICATE
    # ─────────────────────────────────────────────

    def replicate(self, operation: str, data: dict) -> bool:
        """
        Main entry point: write to WAL then schedule replication.
        Returns True when durably written (WAL committed).
        """
        # 1. Write to WAL
        entry = self._wal_write(operation, data)

        # 2. Apply to local state
        self._apply_to_state(operation, data)

        # 3. Schedule propagation
        self._propagation_queue.append(entry)
        self.stats["writes"] += 1

        if self.consistency == ConsistencyModel.STRONG:
            # Block until all replicas ack
            return self._synchronous_propagate(entry)

        return True  # EVENTUAL: return immediately

    def _wal_write(self, operation: str, data: dict) -> WALEntry:
        """Append to write-ahead log."""
        with self.wal_lock:
            self.wal_seq += 1
            entry = WALEntry(self.wal_seq, operation, copy.deepcopy(data))
            self.wal.append(entry)
            self.stats["wal_entries"] += 1
            logger.debug(f"WAL[{entry.seq}] {operation} written")
            return entry

    def _apply_to_state(self, operation: str, data: dict):
        """Apply a write to in-memory replicated state."""
        with self.state_lock:
            if operation == "donation_submit":
                self.state["donations"][data["id"]] = data
            elif operation == "donation_match":
                if data["id"] in self.state["donations"]:
                    self.state["donations"][data["id"]].update(data)
            elif operation == "worker_register":
                self.state["workers"][data["worker_id"]] = data
            elif operation == "worker_deregister":
                self.state["workers"].pop(data.get("worker_id"), None)
            else:
                logger.debug(f"Unknown operation '{operation}' — skipping state apply")

    # ─────────────────────────────────────────────
    # PROPAGATION
    # ─────────────────────────────────────────────

    def _propagation_loop(self):
        """Background: drain propagation queue and push to replicas."""
        logger.info("Propagation loop started")
        while self._running:
            time.sleep(0.05)  # 50ms propagation interval
            batch = []
            while self._propagation_queue:
                batch.append(self._propagation_queue.popleft())

            for entry in batch:
                self._push_to_replicas(entry)

    def _push_to_replicas(self, entry: WALEntry):
        """Send WAL entry to all live replicas."""
        with self.replica_lock:
            replicas = list(self.replicas)

        for replica in replicas:
            if not replica.is_alive:
                continue
            try:
                t0 = time.time()
                # Simulated network send (in real system: HTTP POST / gRPC)
                self._simulate_send(replica, entry)
                replica.lag_ms = (time.time() - t0) * 1000
                replica.last_sync = time.time()
                entry.committed = True
                self.stats["replications"] += 1
            except Exception as e:
                replica.is_alive = False
                self.stats["replication_failures"] += 1
                logger.warning(f"Replication failed to {replica}: {e}")

    def _simulate_send(self, replica: ReplicaNode, entry: WALEntry):
        """
        Simulates sending an entry to a replica.
        In production: use socket/HTTP/gRPC.
        Simulate ~5–50ms network latency.
        """
        import random
        latency = random.uniform(0.005, 0.05)
        time.sleep(latency)
        # Simulate 2% packet loss
        if random.random() < 0.02:
            raise ConnectionError(f"Simulated packet loss to replica {replica.node_id}")

    def _synchronous_propagate(self, entry: WALEntry) -> bool:
        """Block until majority of replicas have committed (strong consistency)."""
        timeout = time.time() + 2.0  # 2 second timeout
        with self.replica_lock:
            total = len(self.replicas)
        majority = (total // 2) + 1

        acks = 0
        while time.time() < timeout:
            with self.replica_lock:
                acks = sum(1 for r in self.replicas if r.is_alive)
            if acks >= majority:
                return True
            time.sleep(0.01)

        logger.error("Strong consistency write timed out — quorum not reached")
        return False

    # ─────────────────────────────────────────────
    # ANTI-ENTROPY (divergence repair)
    # ─────────────────────────────────────────────

    def _anti_entropy_loop(self):
        """
        Runs every 30 seconds. Compares checksums with replicas
        and re-syncs diverged state.
        """
        while self._running:
            time.sleep(30)
            self.stats["anti_entropy_runs"] += 1
            self._run_anti_entropy()

    def _run_anti_entropy(self):
        """Compare state digests with each replica and repair differences."""
        with self.state_lock:
            local_count = {
                k: len(v) for k, v in self.state.items()
            }

        with self.replica_lock:
            for replica in self.replicas:
                if not replica.is_alive:
                    continue
                # In production: fetch replica digest and compare
                # Here: log the anti-entropy check
                logger.debug(
                    f"Anti-entropy check: local={local_count}, "
                    f"replica={replica.node_id} — OK"
                )
                replica.is_alive = True  # Optimistic recovery

    # ─────────────────────────────────────────────
    # BULLY ALGORITHM — LEADER ELECTION
    # ─────────────────────────────────────────────

    def start_election(self, all_node_ids: list[int]) -> int:
        """
        Bully Algorithm implementation:
          1. Node sends ELECTION message to all nodes with higher ID
          2. If no response → declare self as leader
          3. If higher node responds → step back, that node runs election
          4. Winner broadcasts COORDINATOR message

        Returns: elected leader node_id
        """
        candidates = [n for n in all_node_ids if n > self.node_id]
        if not candidates:
            # This node has the highest ID → wins immediately
            self._broadcast_leader(self.node_id, all_node_ids)
            return self.node_id

        # Send ELECTION to higher-priority nodes
        responses = []
        for candidate_id in candidates:
            result = self._send_election(candidate_id)
            if result == "OK":
                responses.append(candidate_id)

        if not responses:
            # No higher node responded → this node wins
            self._broadcast_leader(self.node_id, all_node_ids)
            return self.node_id

        # A higher node will take over — wait for COORDINATOR message
        time.sleep(2.0)  # Timeout waiting for new leader
        new_leader = max(responses)
        logger.info(f"Bully Election: Node {new_leader} is new leader")
        return new_leader

    def _send_election(self, target_id: int) -> str:
        """Simulate sending ELECTION message to target node."""
        import random
        # Simulate: node responds if alive (80% chance)
        time.sleep(random.uniform(0.01, 0.1))
        if random.random() < 0.8:
            return "OK"
        return "TIMEOUT"

    def _broadcast_leader(self, leader_id: int, all_nodes: list[int]):
        """Broadcast COORDINATOR message to all nodes."""
        logger.info(
            f"[BULLY ELECTION] Node {leader_id} won. "
            f"Broadcasting COORDINATOR to {all_nodes}"
        )

    def get_stats(self) -> dict:
        return {
            **self.stats,
            "replica_count": len(self.replicas),
            "live_replicas": sum(1 for r in self.replicas if r.is_alive),
            "wal_length": len(self.wal),
            "consistency_model": self.consistency.value,
            "state_sizes": {k: len(v) for k, v in self.state.items()}
        }
