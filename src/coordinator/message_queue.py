"""
message_queue.py — IPC Message Queue
=====================================
Implements a thread-safe, bounded FIFO message queue simulating
inter-process communication (IPC) between Coordinator and Worker Nodes.

Supports:
  - Producer-Consumer model with condition variables
  - Message priority levels
  - Dead-letter queue for failed messages
  - Async processing loop

CO Mapping: CO2 (Process, Communication & Coordination)
"""

import threading
import time
import logging
from collections import deque
from datetime import datetime

logger = logging.getLogger(__name__)


class Message:
    """Represents a single IPC message."""

    PRIORITIES = {"HIGH": 0, "NORMAL": 1, "LOW": 2}

    def __init__(self, msg_type: str, payload: dict, priority: str = "NORMAL"):
        self.id = f"MSG-{int(time.time()*1000) % 1000000}"
        self.type = msg_type
        self.payload = payload
        self.priority = self.PRIORITIES.get(priority, 1)
        self.created_at = datetime.now().isoformat()
        self.attempts = 0

    def __repr__(self):
        return f"<Message id={self.id} type={self.type} priority={self.priority}>"


class MessageQueue:
    """
    Bounded, thread-safe message queue with:
      - Blocking enqueue (waits if full)
      - Blocking dequeue (waits if empty)
      - Priority ordering
      - Dead-letter queue for max-retry exceeded messages
    """

    MAX_RETRIES = 3

    def __init__(self, capacity: int = 1000):
        self.capacity = capacity
        self._queue: deque = deque()
        self._dlq: deque = deque()       # Dead-letter queue
        self._lock = threading.Lock()
        self._not_empty = threading.Condition(self._lock)
        self._not_full = threading.Condition(self._lock)
        self._running = True

        # Registered handlers: {msg_type: callable}
        self._handlers: dict = {}

        # Stats
        self.stats = {
            "enqueued": 0,
            "dequeued": 0,
            "processed": 0,
            "failed": 0,
            "dlq_count": 0
        }

    def register_handler(self, msg_type: str, handler):
        """Register a callback for a specific message type."""
        self._handlers[msg_type] = handler
        logger.debug(f"Handler registered for '{msg_type}'")

    def enqueue(self, payload: dict, msg_type: str = None,
                priority: str = "NORMAL", block: bool = True) -> bool:
        """
        Add a message to the queue.
        If payload is a raw dict with 'type' key, wraps it automatically.
        Blocks if queue is full.
        """
        if isinstance(payload, dict) and "type" in payload and msg_type is None:
            msg_type = payload.pop("type")

        msg = Message(msg_type=msg_type or "GENERIC", payload=payload, priority=priority)

        with self._not_full:
            if not block and len(self._queue) >= self.capacity:
                logger.warning(f"Queue full — dropping {msg}")
                return False

            while len(self._queue) >= self.capacity:
                self._not_full.wait(timeout=1.0)

            # Insert sorted by priority (0 = highest)
            inserted = False
            for i, existing in enumerate(self._queue):
                if msg.priority < existing.priority:
                    self._queue.insert(i, msg)
                    inserted = True
                    break
            if not inserted:
                self._queue.append(msg)

            self.stats["enqueued"] += 1
            self._not_empty.notify_all()

        return True

    def dequeue(self, timeout: float = 5.0):
        """
        Remove and return the next message.
        Blocks until a message is available or timeout occurs.
        """
        with self._not_empty:
            deadline = time.time() + timeout
            while not self._queue:
                remaining = deadline - time.time()
                if remaining <= 0:
                    return None
                self._not_empty.wait(timeout=remaining)

            msg = self._queue.popleft()
            self.stats["dequeued"] += 1
            self._not_full.notify_all()
            return msg

    def process_loop(self):
        """
        Background processing thread:
        Continuously dequeues and dispatches messages to registered handlers.
        """
        logger.info("MessageQueue processing loop started")
        while self._running:
            msg = self.dequeue(timeout=1.0)
            if msg is None:
                continue

            handler = self._handlers.get(msg.type)
            if handler is None:
                # Default: log and discard
                logger.debug(f"No handler for message type '{msg.type}' — discarding {msg}")
                continue

            msg.attempts += 1
            try:
                handler(msg.payload)
                self.stats["processed"] += 1
                logger.debug(f"Processed {msg}")
            except Exception as e:
                logger.error(f"Error processing {msg}: {e}")
                self.stats["failed"] += 1
                if msg.attempts < self.MAX_RETRIES:
                    # Re-enqueue with lower priority
                    self.enqueue(msg.payload, msg_type=msg.type, priority="LOW")
                else:
                    # Send to dead-letter queue
                    self._dlq.append(msg)
                    self.stats["dlq_count"] += 1
                    logger.warning(f"Message {msg.id} moved to DLQ after {msg.attempts} attempts")

    def size(self) -> int:
        with self._lock:
            return len(self._queue)

    def dlq_size(self) -> int:
        return len(self._dlq)

    def stop(self):
        self._running = False

    def get_stats(self) -> dict:
        return {
            **self.stats,
            "current_size": self.size(),
            "dlq_size": self.dlq_size(),
            "capacity": self.capacity
        }

    def __repr__(self):
        return f"<MessageQueue size={self.size()}/{self.capacity}>"


# ── Shared Memory Segment (simulated) ──

class SharedMemoryStore:
    """
    Simulates a shared memory segment for fast IPC between co-located processes.
    Uses a dictionary protected by a read-write lock.

    In a real deployment, this would use Python's `multiprocessing.shared_memory`
    or POSIX shared memory (mmap).
    """

    def __init__(self):
        self._store: dict = {}
        self._rw_lock = threading.RLock()
        self._readers = 0
        self._read_lock = threading.Lock()

    def write(self, key: str, value):
        """Exclusive write."""
        with self._rw_lock:
            self._store[key] = {
                "value": value,
                "written_at": time.time()
            }

    def read(self, key: str):
        """Concurrent read."""
        with self._rw_lock:
            entry = self._store.get(key)
            return entry["value"] if entry else None

    def delete(self, key: str):
        with self._rw_lock:
            self._store.pop(key, None)

    def keys(self):
        with self._rw_lock:
            return list(self._store.keys())

    def snapshot(self) -> dict:
        with self._rw_lock:
            return {k: v["value"] for k, v in self._store.items()}
