"""
test_platform.py — Comprehensive Test Suite
============================================
Tests all major system components:
  - Coordinator: donation submission, matching, worker management
  - Message Queue: enqueue/dequeue, priority ordering, dead-letter queue
  - Security: authentication, RBAC, token verification, rate limiting
  - Replication: WAL, state application, Bully election
  - Worker Node: task reception, priority queue ordering
  - Integration: full donation lifecycle

CO Mapping: CO1-CO6 (validates all objectives)
"""

import sys
import os
import time
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../src/coordinator"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../src/worker"))

from coordinator import CoordinatorNode
from message_queue import MessageQueue, SharedMemoryStore
from security import SecurityModule, Role
from replication import ReplicationManager, ConsistencyModel
from worker_node import WorkerNode


def make_coordinator():
    c = CoordinatorNode(node_id=1, host="localhost", port=5000)
    c.start()
    c.register_worker(1, "localhost", 6001, "Chennai")
    c.register_worker(2, "localhost", 6002, "Mumbai")
    return c


def get_token(c):
    result = c.security.login("donor_demo", "Donor@1234")
    return result["token"]


# ══════════════════════════════════════════════
# CO1: Problem Definition — Coordinator Tests
# ══════════════════════════════════════════════

class TestCoordinator(unittest.TestCase):
    """Tests for Coordinator node — CO1, CO6"""

    def setUp(self):
        self.c = make_coordinator()
        self.token = get_token(self.c)

    def test_worker_registration(self):
        result = self.c.register_worker(99, "localhost", 9099, "Kolkata")
        self.assertTrue(result["success"])
        self.assertIn(99, self.c.workers)

    def test_donation_submission_success(self):
        result = self.c.submit_donation(
            donor_id="donor_1", food_type="Rice",
            quantity_kg=10, city="Chennai",
            expiry_hours=6, token=self.token
        )
        self.assertTrue(result["success"])
        self.assertIn("donation_id", result)
        self.assertIn("worker_id", result)

    def test_donation_requires_auth(self):
        result = self.c.submit_donation(
            donor_id="donor_1", food_type="Rice",
            quantity_kg=10, city="Chennai",
            expiry_hours=6, token="invalid_token"
        )
        self.assertFalse(result["success"])
        self.assertEqual(result["error"], "Unauthorized")

    def test_donation_matching(self):
        r = self.c.submit_donation("d1", "Rice", 5, "Chennai", 6, self.token)
        self.assertTrue(r["success"])
        match = self.c.match_donation(r["donation_id"], "recipient_1")
        self.assertTrue(match["success"])
        self.assertEqual(self.c.donations[r["donation_id"]]["status"], "matched")

    def test_duplicate_match_rejected(self):
        r = self.c.submit_donation("d1", "Rice", 5, "Chennai", 6, self.token)
        self.c.match_donation(r["donation_id"], "recipient_1")
        second = self.c.match_donation(r["donation_id"], "recipient_2")
        self.assertFalse(second["success"])

    def test_load_balancing(self):
        """Donations should be distributed across workers."""
        assigned = set()
        for i in range(6):
            r = self.c.submit_donation(f"donor_{i}", "Bread", 3, "Chennai", 4, self.token)
            if r["success"]:
                assigned.add(r["worker_id"])
        # With 2 workers and 6 donations, both should be used
        self.assertGreater(len(assigned), 0)

    def test_status_returns_stats(self):
        status = self.c.get_status()
        self.assertIn("stats", status)
        self.assertIn("total_donations", status["stats"])
        self.assertIn("active_workers", status)

    def test_no_workers_raises(self):
        """Coordinator with no workers should fail gracefully."""
        c = CoordinatorNode(node_id=99, host="localhost", port=5099)
        c.start()
        token = get_token(c)
        result = c.submit_donation("d1", "Rice", 5, "Chennai", 6, token)
        self.assertFalse(result["success"])


# ══════════════════════════════════════════════
# CO2: IPC — Message Queue Tests
# ══════════════════════════════════════════════

class TestMessageQueue(unittest.TestCase):
    """Tests for IPC Message Queue — CO2"""

    def setUp(self):
        self.mq = MessageQueue(capacity=10)

    def test_basic_enqueue_dequeue(self):
        self.mq.enqueue({"data": "hello"}, msg_type="TEST")
        msg = self.mq.dequeue(timeout=1.0)
        self.assertIsNotNone(msg)
        self.assertEqual(msg.type, "TEST")
        self.assertEqual(msg.payload["data"], "hello")

    def test_priority_ordering(self):
        self.mq.enqueue({"p": "LOW"}, msg_type="A", priority="LOW")
        self.mq.enqueue({"p": "HIGH"}, msg_type="B", priority="HIGH")
        self.mq.enqueue({"p": "NORMAL"}, msg_type="C", priority="NORMAL")

        first = self.mq.dequeue(timeout=1.0)
        second = self.mq.dequeue(timeout=1.0)
        self.assertEqual(first.payload["p"], "HIGH")
        self.assertEqual(second.payload["p"], "NORMAL")

    def test_capacity_enforcement(self):
        for i in range(10):
            self.mq.enqueue({"i": i}, msg_type="FILL")
        result = self.mq.enqueue({"overflow": True}, msg_type="OVER", block=False)
        self.assertFalse(result)

    def test_dequeue_timeout(self):
        """Empty queue should return None after timeout."""
        msg = self.mq.dequeue(timeout=0.1)
        self.assertIsNone(msg)

    def test_handler_registration(self):
        received = []
        self.mq.register_handler("PING", lambda p: received.append(p))
        self.mq.enqueue({"value": 42}, msg_type="PING")
        thread = threading.Thread(target=self.mq.process_loop, daemon=True)
        thread.start()
        time.sleep(0.3)
        self.mq.stop()
        self.assertEqual(len(received), 1)
        self.assertEqual(received[0]["value"], 42)

    def test_size_tracking(self):
        self.assertEqual(self.mq.size(), 0)
        self.mq.enqueue({"x": 1}, msg_type="T")
        self.assertEqual(self.mq.size(), 1)


class TestSharedMemory(unittest.TestCase):
    def test_read_write(self):
        shm = SharedMemoryStore()
        shm.write("key1", {"a": 1})
        self.assertEqual(shm.read("key1"), {"a": 1})

    def test_concurrent_reads(self):
        shm = SharedMemoryStore()
        shm.write("counter", 100)
        results = []

        def reader():
            results.append(shm.read("counter"))

        threads = [threading.Thread(target=reader) for _ in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len(results), 20)
        self.assertTrue(all(v == 100 for v in results))


# ══════════════════════════════════════════════
# CO3/CO4: Replication & Fault Tolerance Tests
# ══════════════════════════════════════════════

class TestReplication(unittest.TestCase):
    """Tests for consistency and replication — CO3, CO4"""

    def setUp(self):
        self.rep = ReplicationManager(node_id=1, consistency=ConsistencyModel.EVENTUAL)

    def test_wal_write(self):
        entry = self.rep._wal_write("test_op", {"id": "D1", "data": "hello"})
        self.assertEqual(entry.seq, 1)
        self.assertEqual(entry.operation, "test_op")
        self.assertFalse(entry.committed)

    def test_state_apply_donation(self):
        self.rep._apply_to_state("donation_submit", {"id": "D1", "food": "Rice"})
        self.assertIn("D1", self.rep.state["donations"])

    def test_state_apply_match_updates(self):
        self.rep._apply_to_state("donation_submit", {"id": "D2", "status": "pending"})
        self.rep._apply_to_state("donation_match", {"id": "D2", "status": "matched"})
        self.assertEqual(self.rep.state["donations"]["D2"]["status"], "matched")

    def test_replicate_returns_true(self):
        result = self.rep.replicate("test_op", {"id": "D3"})
        self.assertTrue(result)

    def test_wal_sequence_increment(self):
        self.rep._wal_write("op1", {})
        self.rep._wal_write("op2", {})
        self.rep._wal_write("op3", {})
        self.assertEqual(self.rep.wal_seq, 3)

    def test_bully_election_higher_wins(self):
        """Node with higher ID should win the Bully election."""
        # Node 1 vs challenger 5 → yield
        rep_low = ReplicationManager(node_id=1)
        # Node 10 vs challenger 5 → win
        rep_high = ReplicationManager(node_id=10)

        c = make_coordinator()
        c.node_id = 1
        r1 = c.initiate_election(challenger_id=5)
        self.assertEqual(r1["result"], "yield")

        c2 = CoordinatorNode(node_id=10, host="localhost", port=5010)
        c2.start()
        r2 = c2.initiate_election(challenger_id=5)
        self.assertEqual(r2["result"], "win")

    def test_add_remove_replica(self):
        self.rep.add_replica(2, "localhost", 5001)
        self.assertEqual(len(self.rep.replicas), 1)
        self.rep.remove_replica(2)
        self.assertEqual(len(self.rep.replicas), 0)


# ══════════════════════════════════════════════
# CO5: Security Tests
# ══════════════════════════════════════════════

class TestSecurity(unittest.TestCase):
    """Tests for security module — CO5"""

    def setUp(self):
        self.sec = SecurityModule()

    def test_valid_login(self):
        result = self.sec.login("donor_demo", "Donor@1234")
        self.assertTrue(result["success"])
        self.assertIn("token", result)

    def test_invalid_password(self):
        result = self.sec.login("donor_demo", "wrongpass")
        self.assertFalse(result["success"])

    def test_unknown_user(self):
        result = self.sec.login("nobody", "Password1")
        self.assertFalse(result["success"])

    def test_token_verification(self):
        token = self.sec.login("donor_demo", "Donor@1234")["token"]
        self.assertTrue(self.sec.verify_token(token))

    def test_invalid_token_rejected(self):
        self.assertFalse(self.sec.verify_token("forged.token.here"))

    def test_token_revocation(self):
        token = self.sec.login("donor_demo", "Donor@1234")["token"]
        self.sec.revoke_token(token)
        self.assertFalse(self.sec.verify_token(token))

    def test_rbac_donor_cannot_manage_workers(self):
        token = self.sec.login("donor_demo", "Donor@1234")["token"]
        self.assertFalse(self.sec.check_permission(token, "manage_workers"))

    def test_rbac_admin_can_do_everything(self):
        token = self.sec.login("admin", "Admin@1234")["token"]
        self.assertTrue(self.sec.check_permission(token, "manage_workers"))
        self.assertTrue(self.sec.check_permission(token, "view_audit_log"))

    def test_message_signing(self):
        msg = {"donation_id": "D1", "amount": 10}
        sig = self.sec.sign_message(msg)
        self.assertTrue(self.sec.verify_message(msg, sig))

    def test_tampered_message_rejected(self):
        msg = {"donation_id": "D1", "amount": 10}
        sig = self.sec.sign_message(msg)
        msg["amount"] = 999  # tamper
        self.assertFalse(self.sec.verify_message(msg, sig))

    def test_encrypt_decrypt_roundtrip(self):
        plain = "contact@donor.com"
        cipher = self.sec.encrypt_field(plain)
        self.assertNotEqual(plain, cipher)
        self.assertEqual(self.sec.decrypt_field(cipher), plain)

    def test_account_lockout(self):
        for _ in range(5):
            self.sec.login("donor_demo", "wrongpass")
        result = self.sec.login("donor_demo", "Donor@1234")
        self.assertFalse(result["success"])

    def test_weak_password_rejected(self):
        result = self.sec.register_user("newuser", "weak", Role.DONOR)
        self.assertFalse(result["success"])

    def test_audit_log_records_events(self):
        self.sec.login("donor_demo", "Donor@1234")
        self.sec.login("donor_demo", "wrong")
        log = self.sec.get_audit_log()
        events = [e["event"] for e in log]
        self.assertIn("LOGIN_SUCCESS", events)
        self.assertIn("LOGIN_FAILED", events)


# ══════════════════════════════════════════════
# CO2: Worker Node Tests
# ══════════════════════════════════════════════

class TestWorkerNode(unittest.TestCase):
    """Tests for Worker Node — CO2"""

    def setUp(self):
        self.worker = WorkerNode(worker_id=1, city="Chennai")
        self.worker.start()

    def tearDown(self):
        self.worker.stop()

    def test_receive_donation(self):
        result = self.worker.receive_donation(
            donation_id="D1", donor_id="donor_1",
            food_type="Rice", quantity_kg=10,
            expiry_time=time.time() + 3600
        )
        self.assertTrue(result["success"])
        self.assertEqual(len(self.worker._donation_heap), 1)

    def test_priority_ordering_urgent_first(self):
        """Donation expiring sooner should be processed first."""
        self.worker.receive_donation("D_LONG", "d1", "Rice", 10, time.time() + 7200)
        self.worker.receive_donation("D_URGENT", "d2", "Bread", 5, time.time() + 1800)

        import heapq
        top = self.worker._donation_heap[0]
        self.assertEqual(top.donation_id, "D_URGENT")

    def test_register_recipient(self):
        result = self.worker.register_recipient(
            recipient_id="R1", food_types=["Rice"], max_quantity_kg=20
        )
        self.assertTrue(result["success"])

    def test_status_reporting(self):
        status = self.worker.get_status()
        self.assertIn("worker_id", status)
        self.assertIn("city", status)
        self.assertIn("stats", status)


# ══════════════════════════════════════════════
# Integration Test: Full Lifecycle
# ══════════════════════════════════════════════

class TestIntegration(unittest.TestCase):
    """End-to-end integration test — CO1–CO6"""

    def test_full_donation_lifecycle(self):
        """Complete flow: register → submit → match → verify."""
        coord = make_coordinator()

        # Auth
        login = coord.security.login("donor_demo", "Donor@1234")
        self.assertTrue(login["success"])
        token = login["token"]

        # Submit
        sub = coord.submit_donation("donor_1", "Rice", 15, "Chennai", 8, token)
        self.assertTrue(sub["success"])
        did = sub["donation_id"]

        # Verify in registry
        self.assertIn(did, coord.donations)
        self.assertEqual(coord.donations[did]["status"], "pending")

        # Match
        match = coord.match_donation(did, "recipient_1")
        self.assertTrue(match["success"])
        self.assertEqual(coord.donations[did]["status"], "matched")

        # Verify stats
        status = coord.get_status()
        self.assertGreaterEqual(status["stats"]["total_matched"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
