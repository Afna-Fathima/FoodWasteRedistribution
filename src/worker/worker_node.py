"""
worker_node.py — Distributed Worker Node
==========================================
Each worker node manages donations for a specific city/region.
Handles:
  - Local donation matching using priority queue
  - IPC with coordinator via sockets + message queues
  - Synchronization using mutex/semaphores
  - Heartbeat pinging to coordinator
  - Pickup scheduling with multiple threads

CO Mapping: CO2 (Process, Communication & Coordination)
"""

import threading
import time
import logging
import socket
import json
import queue
import heapq
import random
from datetime import datetime
from dataclasses import dataclass, field
from typing import Optional

logger = logging.getLogger(__name__)


@dataclass(order=True)
class DonationTask:
    """Priority queue item: lower expiry = higher priority."""
    expiry_time: float
    donation_id: str = field(compare=False)
    food_type: str = field(compare=False)
    quantity_kg: float = field(compare=False)
    donor_id: str = field(compare=False)
    city: str = field(compare=False)
    status: str = field(default="pending", compare=False)


class WorkerNode:
    """
    Worker node in the distributed food redistribution system.

    Implements:
      - Multi-threaded task processing (producer-consumer)
      - Priority queue for urgent donations (expiring soon)
      - Mutex-protected shared state
      - Socket-based IPC with coordinator
      - Periodic heartbeat to report health
    """

    HEARTBEAT_INTERVAL = 5   # seconds
    MATCH_TIMEOUT = 30       # seconds before donation is escalated
    THREAD_POOL_SIZE = 4     # concurrent matcher threads

    def __init__(self, worker_id: int, city: str,
                 coordinator_host: str = "localhost",
                 coordinator_port: int = 5000):
        self.worker_id = worker_id
        self.city = city
        self.coordinator_host = coordinator_host
        self.coordinator_port = coordinator_port
        self.is_running = False

        # Priority queue of DonationTask (min-heap by expiry_time)
        self._donation_heap: list = []
        self._heap_lock = threading.Lock()
        self._heap_not_empty = threading.Condition(self._heap_lock)

        # Recipient waiting queue (FIFO)
        self._recipient_queue: queue.Queue = queue.Queue(maxsize=500)

        # Completed matches log
        self._matches: list = []
        self._match_lock = threading.Lock()

        # Semaphore: limits concurrent matching operations
        self._match_semaphore = threading.Semaphore(self.THREAD_POOL_SIZE)

        # Barrier: used for synchronized batch processing
        self._batch_barrier = threading.Barrier(
            self.THREAD_POOL_SIZE,
            action=self._barrier_action
        )

        # Shared state with RW-lock simulation
        self._stats = {
            "tasks_received": 0,
            "tasks_matched": 0,
            "tasks_expired": 0,
            "tasks_escalated": 0,
            "heartbeats_sent": 0,
            "uptime_start": datetime.now().isoformat()
        }
        self._stats_lock = threading.Lock()

        logger.info(
            f"WorkerNode {worker_id} initialized for city: {city} | "
            f"Coordinator: {coordinator_host}:{coordinator_port}"
        )

    # ─────────────────────────────────────────────
    # LIFECYCLE
    # ─────────────────────────────────────────────

    def start(self):
        """Start all worker threads."""
        self.is_running = True
        threads = [
            threading.Thread(target=self._heartbeat_thread, daemon=True, name="Heartbeat"),
            threading.Thread(target=self._expiry_monitor_thread, daemon=True, name="ExpiryMonitor"),
        ]
        # Matcher thread pool
        for i in range(self.THREAD_POOL_SIZE):
            threads.append(threading.Thread(
                target=self._matcher_thread, args=(i,), daemon=True,
                name=f"Matcher-{i}"
            ))

        for t in threads:
            t.start()

        logger.info(
            f"Worker {self.worker_id} ({self.city}) started with "
            f"{self.THREAD_POOL_SIZE} matcher threads"
        )

    def stop(self):
        self.is_running = False
        logger.info(f"Worker {self.worker_id} stopping...")

    # ─────────────────────────────────────────────
    # DONATION INGESTION (called by Coordinator via IPC)
    # ─────────────────────────────────────────────

    def receive_donation(self, donation_id: str, donor_id: str, food_type: str,
                         quantity_kg: float, expiry_time: float) -> dict:
        """
        Accept a new donation task from the coordinator.
        Inserts into priority heap (sorted by expiry — urgent first).
        """
        task = DonationTask(
            expiry_time=expiry_time,
            donation_id=donation_id,
            food_type=food_type,
            quantity_kg=quantity_kg,
            donor_id=donor_id,
            city=self.city
        )
        with self._heap_not_empty:
            heapq.heappush(self._donation_heap, task)
            with self._stats_lock:
                self._stats["tasks_received"] += 1
            self._heap_not_empty.notify_all()

        logger.info(
            f"Worker {self.worker_id}: Received donation {donation_id} "
            f"({food_type}, {quantity_kg}kg) expiry in "
            f"{(expiry_time - time.time())/3600:.1f}h"
        )
        return {"success": True, "queued": True, "worker": self.worker_id}

    def register_recipient(self, recipient_id: str, food_types: list,
                           max_quantity_kg: float, priority: str = "normal") -> dict:
        """
        Register a recipient's pickup request.
        Placed in FIFO queue; matched with next available donation.
        """
        request = {
            "recipient_id": recipient_id,
            "food_types": food_types,
            "max_quantity_kg": max_quantity_kg,
            "priority": priority,
            "registered_at": time.time()
        }
        try:
            self._recipient_queue.put(request, timeout=2.0)
            return {"success": True, "message": "Pickup request registered"}
        except queue.Full:
            return {"success": False, "error": "Worker queue full — try another node"}

    # ─────────────────────────────────────────────
    # MATCHER THREADS (Producer-Consumer Pattern)
    # ─────────────────────────────────────────────

    def _matcher_thread(self, thread_id: int):
        """
        Worker thread: continuously dequeues donations and attempts to match
        them with waiting recipients.

        Uses semaphore to limit concurrent access to the match operation.
        """
        logger.debug(f"Matcher thread {thread_id} started")
        while self.is_running:
            # Wait for a donation to become available
            with self._heap_not_empty:
                while not self._donation_heap and self.is_running:
                    self._heap_not_empty.wait(timeout=1.0)
                if not self.is_running:
                    break
                task = heapq.heappop(self._donation_heap)

            # Check expiry
            if time.time() > task.expiry_time:
                logger.warning(
                    f"Donation {task.donation_id} expired before matching"
                )
                with self._stats_lock:
                    self._stats["tasks_expired"] += 1
                continue

            # Acquire semaphore: limits concurrent matching
            with self._match_semaphore:
                matched = self._attempt_match(task, thread_id)
                if matched:
                    with self._stats_lock:
                        self._stats["tasks_matched"] += 1
                else:
                    # Re-queue if no recipient available
                    if time.time() < task.expiry_time:
                        with self._heap_not_empty:
                            heapq.heappush(self._donation_heap, task)
                        time.sleep(0.5)  # Back-off before retry

    def _attempt_match(self, task: DonationTask, thread_id: int) -> bool:
        """
        Try to match a donation with a registered recipient.
        Returns True if match successful.
        """
        try:
            recipient = self._recipient_queue.get(timeout=0.5)
        except queue.Empty:
            return False

        # Check compatibility
        compatible = (
            not recipient["food_types"] or
            task.food_type in recipient["food_types"]
        ) and task.quantity_kg <= recipient["max_quantity_kg"]

        if not compatible:
            # Put recipient back
            self._recipient_queue.put(recipient)
            return False

        # Record match
        match = {
            "donation_id": task.donation_id,
            "recipient_id": recipient["recipient_id"],
            "food_type": task.food_type,
            "quantity_kg": task.quantity_kg,
            "matched_at": datetime.now().isoformat(),
            "matched_by_thread": thread_id,
            "worker_id": self.worker_id
        }
        with self._match_lock:
            self._matches.append(match)

        # Notify coordinator (simulated IPC call)
        self._notify_coordinator_match(match)

        logger.info(
            f"[Thread-{thread_id}] Matched {task.donation_id} → "
            f"{recipient['recipient_id']} ({task.food_type}, {task.quantity_kg}kg)"
        )
        return True

    def _barrier_action(self):
        """Called when all threads reach the batch barrier — for batch stats."""
        logger.debug(f"Worker {self.worker_id}: All matcher threads synced at barrier")

    # ─────────────────────────────────────────────
    # HEARTBEAT (IPC with Coordinator)
    # ─────────────────────────────────────────────

    def _heartbeat_thread(self):
        """Send periodic heartbeat to coordinator via simulated socket IPC."""
        while self.is_running:
            time.sleep(self.HEARTBEAT_INTERVAL)
            self._send_heartbeat()

    def _send_heartbeat(self):
        """
        Send heartbeat message to coordinator.
        In production: uses TCP socket to coordinator_host:coordinator_port
        """
        payload = {
            "type": "HEARTBEAT",
            "worker_id": self.worker_id,
            "city": self.city,
            "pending_donations": len(self._donation_heap),
            "pending_recipients": self._recipient_queue.qsize(),
            "stats": self._stats,
            "timestamp": time.time()
        }
        # Simulate socket send
        try:
            # In production:
            # with socket.create_connection((self.coordinator_host, self.coordinator_port), timeout=2) as s:
            #     s.sendall(json.dumps(payload).encode())
            with self._stats_lock:
                self._stats["heartbeats_sent"] += 1
            logger.debug(f"Worker {self.worker_id}: Heartbeat sent")
        except Exception as e:
            logger.warning(f"Worker {self.worker_id}: Heartbeat failed: {e}")

    def _notify_coordinator_match(self, match: dict):
        """Notify coordinator of a successful match (async IPC)."""
        message = {
            "type": "MATCH_COMPLETED",
            "worker_id": self.worker_id,
            **match
        }
        # In production: use message queue or REST call
        logger.debug(f"Match notification sent to coordinator: {match['donation_id']}")

    # ─────────────────────────────────────────────
    # EXPIRY MONITOR
    # ─────────────────────────────────────────────

    def _expiry_monitor_thread(self):
        """
        Background: scans donation heap every 60s.
        Removes expired donations and escalates to coordinator.
        """
        while self.is_running:
            time.sleep(60)
            now = time.time()
            expired = []
            with self._heap_lock:
                remaining = []
                for task in self._donation_heap:
                    if now > task.expiry_time:
                        expired.append(task)
                    else:
                        heapq.heappush(remaining, task)
                self._donation_heap = remaining

            for task in expired:
                logger.warning(
                    f"Expiry monitor: Donation {task.donation_id} expired"
                )
                with self._stats_lock:
                    self._stats["tasks_expired"] += 1

    # ─────────────────────────────────────────────
    # STATUS
    # ─────────────────────────────────────────────

    def get_status(self) -> dict:
        with self._stats_lock:
            stats = dict(self._stats)
        return {
            "worker_id": self.worker_id,
            "city": self.city,
            "pending_donations": len(self._donation_heap),
            "pending_recipients": self._recipient_queue.qsize(),
            "recent_matches": self._matches[-10:],
            "total_matches": len(self._matches),
            "stats": stats,
            "is_running": self.is_running
        }


# ── Entry point ──
if __name__ == "__main__":
    import argparse, sys

    parser = argparse.ArgumentParser()
    parser.add_argument("--id", type=int, required=True)
    parser.add_argument("--city", required=True)
    parser.add_argument("--coordinator", default="localhost:5000")
    args = parser.parse_args()

    host, port = args.coordinator.split(":")
    worker = WorkerNode(
        worker_id=args.id,
        city=args.city,
        coordinator_host=host,
        coordinator_port=int(port)
    )
    worker.start()

    print(f"\n✅ Worker Node {args.id} started — City: {args.city}")
    print(f"   Coordinator: {args.coordinator}")
    print("   Press Ctrl+C to stop.\n")

    try:
        while True:
            time.sleep(5)
            status = worker.get_status()
            print(
                f"  Worker {args.id} | Pending: {status['pending_donations']} "
                f"| Matched: {status['total_matches']} "
                f"| Expired: {status['stats']['tasks_expired']}"
            )
    except KeyboardInterrupt:
        worker.stop()
        print("\nWorker stopped.")
