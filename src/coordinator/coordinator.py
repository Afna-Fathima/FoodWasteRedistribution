"""
coordinator.py — Primary Coordinator Node
=========================================
Handles:
  - Request routing and load balancing across Worker Nodes
  - Leader election via Bully Algorithm
  - Health monitoring of all worker nodes
  - Session management and authentication
  - IPC via message queues

CO Mapping: CO1 (Problem), CO6 (Evaluation/Architecture)
"""

import threading
import time
import json
import socket
import logging
import uuid
from datetime import datetime
from collections import defaultdict

from message_queue import MessageQueue
from replication import ReplicationManager
from security import SecurityModule

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [COORDINATOR] %(levelname)s: %(message)s"
)
logger = logging.getLogger(__name__)


class CoordinatorNode:
    """
    Primary Coordinator in the Distributed Food Waste Redistribution Platform.
    Implements:
      - Bully Algorithm for leader election
      - Round-robin load balancing
      - Heartbeat-based health monitoring
      - Consistent hashing for donation assignment
    """

    def __init__(self, node_id: int, host: str, port: int, is_primary: bool = True):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.is_primary = is_primary
        self.is_alive = True

        # Worker registry: {worker_id: {host, port, city, load, last_seen}}
        self.workers: dict = {}
        self.worker_lock = threading.Lock()

        # Donation registry: {donation_id: DonationRecord}
        self.donations: dict = {}
        self.donation_lock = threading.Lock()

        # Pending match queue
        self.pending_donations = []
        self.pending_recipients = []

        # IPC message queue (inter-process)
        self.mq = MessageQueue(capacity=1000)

        # Replication manager
        self.replication = ReplicationManager(node_id=self.node_id)

        # Security module
        self.security = SecurityModule()

        # Stats
        self.stats = {
            "total_donations": 0,
            "total_matched": 0,
            "total_expired": 0,
            "requests_served": 0,
            "uptime_start": datetime.now().isoformat()
        }

        logger.info(f"Coordinator Node {self.node_id} initialized on {host}:{port}")

    # ─────────────────────────────────────────────
    # WORKER MANAGEMENT
    # ─────────────────────────────────────────────

    def register_worker(self, worker_id: int, host: str, port: int, city: str) -> dict:
        """Register a new worker node."""
        with self.worker_lock:
            self.workers[worker_id] = {
                "worker_id": worker_id,
                "host": host,
                "port": port,
                "city": city,
                "load": 0,
                "active_donations": 0,
                "status": "active",
                "last_seen": time.time(),
                "registered_at": datetime.now().isoformat()
            }
        self.replication.replicate("worker_register", self.workers[worker_id])
        logger.info(f"Worker {worker_id} registered: {city} @ {host}:{port}")
        return {"success": True, "message": f"Worker {worker_id} registered"}

    def deregister_worker(self, worker_id: int):
        """Remove a failed worker and reassign its tasks."""
        with self.worker_lock:
            if worker_id in self.workers:
                city = self.workers[worker_id]["city"]
                del self.workers[worker_id]
                logger.warning(f"Worker {worker_id} ({city}) deregistered — reassigning tasks")
                self._reassign_tasks(worker_id)

    def _select_worker(self) -> int:
        """
        Load-balanced worker selection using weighted round-robin.
        Returns worker_id with lowest current load.
        """
        with self.worker_lock:
            active = {
                wid: w for wid, w in self.workers.items()
                if w["status"] == "active"
            }
            if not active:
                raise RuntimeError("No active workers available")
            return min(active, key=lambda wid: active[wid]["load"])

    def _reassign_tasks(self, failed_worker_id: int):
        """Reassign donations from a failed worker to remaining workers."""
        orphaned = [
            d for d in self.donations.values()
            if d.get("assigned_worker") == failed_worker_id
               and d["status"] == "pending"
        ]
        for donation in orphaned:
            try:
                new_worker = self._select_worker()
                donation["assigned_worker"] = new_worker
                logger.info(
                    f"Reassigned donation {donation['id']} to worker {new_worker}"
                )
            except RuntimeError:
                logger.error("No workers to reassign to — donation queued")

    # ─────────────────────────────────────────────
    # DONATION HANDLING
    # ─────────────────────────────────────────────

    def submit_donation(self, donor_id: str, food_type: str, quantity_kg: float,
                        city: str, expiry_hours: int, token: str) -> dict:
        """
        Accept a donation from an authenticated donor.
        Routes to the appropriate worker node.
        """
        # Authenticate
        if not self.security.verify_token(token):
            return {"success": False, "error": "Unauthorized"}

        donation_id = str(uuid.uuid4())[:8].upper()
        donation = {
            "id": donation_id,
            "donor_id": donor_id,
            "food_type": food_type,
            "quantity_kg": quantity_kg,
            "city": city,
            "expiry_time": time.time() + expiry_hours * 3600,
            "status": "pending",
            "assigned_worker": None,
            "matched_recipient": None,
            "created_at": datetime.now().isoformat()
        }

        with self.donation_lock:
            self.donations[donation_id] = donation
            self.stats["total_donations"] += 1

        # Route to worker
        try:
            worker_id = self._select_worker()
            donation["assigned_worker"] = worker_id
            self.workers[worker_id]["load"] += 1
            self.workers[worker_id]["active_donations"] += 1

            # Push to message queue for async processing
            self.mq.enqueue({
                "type": "NEW_DONATION",
                "donation_id": donation_id,
                "worker_id": worker_id,
                "payload": donation
            })

            # Replicate to backup coordinator
            self.replication.replicate("donation_submit", donation)

            logger.info(
                f"Donation {donation_id} ({food_type}, {quantity_kg}kg) "
                f"assigned to Worker {worker_id}"
            )
            return {"success": True, "donation_id": donation_id, "worker_id": worker_id}

        except RuntimeError as e:
            return {"success": False, "error": str(e)}

    def match_donation(self, donation_id: str, recipient_id: str) -> dict:
        """Match a pending donation to a recipient."""
        with self.donation_lock:
            if donation_id not in self.donations:
                return {"success": False, "error": "Donation not found"}

            d = self.donations[donation_id]
            if d["status"] != "pending":
                return {"success": False, "error": f"Donation already {d['status']}"}
            if time.time() > d["expiry_time"]:
                d["status"] = "expired"
                self.stats["total_expired"] += 1
                return {"success": False, "error": "Donation expired"}

            d["status"] = "matched"
            d["matched_recipient"] = recipient_id
            d["matched_at"] = datetime.now().isoformat()
            self.stats["total_matched"] += 1

            # Update worker load
            wid = d["assigned_worker"]
            if wid in self.workers:
                self.workers[wid]["load"] = max(0, self.workers[wid]["load"] - 1)

            self.replication.replicate("donation_match", d)

        logger.info(f"Donation {donation_id} matched to recipient {recipient_id}")
        return {"success": True, "donation_id": donation_id, "recipient_id": recipient_id}

    # ─────────────────────────────────────────────
    # HEALTH MONITORING
    # ─────────────────────────────────────────────

    def heartbeat_from_worker(self, worker_id: int) -> dict:
        """Receive heartbeat ping from a worker."""
        with self.worker_lock:
            if worker_id in self.workers:
                self.workers[worker_id]["last_seen"] = time.time()
                self.workers[worker_id]["status"] = "active"
        return {"status": "ok", "coordinator_time": time.time()}

    def monitor_workers(self):
        """
        Background thread: checks worker heartbeats every 5 seconds.
        Marks workers as 'failed' if no heartbeat for 15 seconds.
        """
        TIMEOUT = 15  # seconds
        logger.info("Health monitor started")
        while self.is_alive:
            time.sleep(5)
            now = time.time()
            with self.worker_lock:
                for wid, w in self.workers.items():
                    if now - w["last_seen"] > TIMEOUT and w["status"] == "active":
                        w["status"] = "failed"
                        logger.warning(
                            f"Worker {wid} ({w['city']}) marked FAILED — no heartbeat"
                        )
                        threading.Thread(
                            target=self._reassign_tasks, args=(wid,), daemon=True
                        ).start()

    # ─────────────────────────────────────────────
    # LEADER ELECTION — BULLY ALGORITHM
    # ─────────────────────────────────────────────

    def initiate_election(self, challenger_id: int) -> dict:
        """
        Bully Algorithm: A node with higher ID wins.
        Called when backup coordinator detects primary failure.
        """
        logger.info(f"Election initiated by node {challenger_id}")
        if challenger_id > self.node_id:
            # Yield leadership
            self.is_primary = False
            logger.warning(
                f"Node {self.node_id} yields to challenger {challenger_id}"
            )
            return {"result": "yield", "new_leader": challenger_id}
        else:
            # Assert dominance
            logger.info(f"Node {self.node_id} wins election over {challenger_id}")
            return {"result": "win", "leader": self.node_id}

    def get_status(self) -> dict:
        """Return coordinator status for monitoring."""
        self.stats["requests_served"] += 1
        return {
            "node_id": self.node_id,
            "is_primary": self.is_primary,
            "active_workers": sum(
                1 for w in self.workers.values() if w["status"] == "active"
            ),
            "total_workers": len(self.workers),
            "workers": self.workers,
            "donations": self.donations,
            "stats": self.stats,
            "mq_size": self.mq.size(),
            "timestamp": datetime.now().isoformat()
        }

    def start(self):
        """Start background threads."""
        threading.Thread(target=self.monitor_workers, daemon=True).start()
        threading.Thread(target=self.mq.process_loop, daemon=True).start()
        logger.info(f"Coordinator {self.node_id} fully started")


# ── Standalone entry point ──
if __name__ == "__main__":
    import argparse, sys
    sys.path.insert(0, ".")

    parser = argparse.ArgumentParser()
    parser.add_argument("--id", type=int, default=1)
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=5000)
    parser.add_argument("--role", choices=["primary", "backup"], default="primary")
    args = parser.parse_args()

    coord = CoordinatorNode(
        node_id=args.id,
        host=args.host,
        port=args.port,
        is_primary=(args.role == "primary")
    )
    coord.start()

    print(f"\n✅ Coordinator Node {args.id} running as {args.role.upper()}")
    print(f"   Host: {args.host}:{args.port}")
    print("   Press Ctrl+C to stop.\n")

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        coord.is_alive = False
        print("\nCoordinator stopped.")
