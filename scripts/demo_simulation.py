"""
demo_simulation.py — Full System Demonstration
===============================================
Simulates a real-world food redistribution scenario:
  - 3 worker nodes across cities
  - Multiple donors submitting donations
  - Recipients requesting pickups
  - Worker failure + recovery (Bully Algorithm)
  - Replication and consistency demo
  - Performance metrics output
"""

import sys
import os
import time
import random
import threading

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../src/coordinator"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../src/worker"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../src/client"))

from colorama import Fore, Style, init
init(autoreset=True)

from coordinator import CoordinatorNode
from worker_node import WorkerNode
from evaluator import PerformanceEvaluator

FOOD_TYPES = ["Rice", "Bread", "Vegetables", "Fruit", "Dairy", "Cooked Meals", "Pasta"]
CITIES = ["Chennai", "Mumbai", "Delhi"]
DONORS = [f"donor_{i}" for i in range(1, 11)]
RECIPIENTS = [f"recipient_{i}" for i in range(1, 8)]


def banner(text):
    print(f"\n{Fore.GREEN}{'='*60}")
    print(f"  {text}")
    print(f"{'='*60}{Style.RESET_ALL}")


def step(emoji, text):
    print(f"  {emoji}  {text}")


def main():
    banner("🌱 Distributed Food Waste Redistribution Platform — Demo")

    # ── 1. Initialize Coordinator ──
    step("🔧", "Starting Primary Coordinator Node (ID=1, port=5000)...")
    coordinator = CoordinatorNode(node_id=1, host="localhost", port=5000)
    coordinator.start()
    time.sleep(0.2)
    step("✅", "Coordinator started with Bully Election support")

    # ── 2. Register Replica ──
    step("🔁", "Registering Backup Coordinator (ID=2)...")
    coordinator.replication.add_replica(2, "localhost", 5001)
    step("✅", "Replication configured: Eventual Consistency mode")

    # ── 3. Start Worker Nodes ──
    banner("⚙️  Starting Worker Nodes")
    workers = []
    worker_info = [(1, "Chennai"), (2, "Mumbai"), (3, "Delhi")]

    for wid, city in worker_info:
        w = WorkerNode(worker_id=wid, city=city)
        w.start()
        workers.append(w)
        coordinator.register_worker(wid, "localhost", 6000 + wid, city)
        step("🏙️", f"Worker {wid} online — {city}")
        time.sleep(0.1)

    # ── 4. Authentication ──
    banner("🔐 Security — Authentication Demo")
    step("👤", "Logging in as donor_demo...")
    login_result = coordinator.security.login("donor_demo", "Donor@1234")
    token = login_result.get("token")
    step("✅", f"Token issued: {token[:40]}...")

    step("🚫", "Testing invalid login (wrong password)...")
    bad = coordinator.security.login("donor_demo", "wrongpass")
    step("🔒", f"Result: {bad['error']}")

    step("📋", "Checking RBAC permission (donor can submit_donation)...")
    has_perm = coordinator.security.check_permission(token, "submit_donation")
    step("✅", f"Permission granted: {has_perm}")

    # ── 5. Submit Donations ──
    banner("🍱 Submitting Donations")
    donation_ids = []

    for i in range(10):
        food = random.choice(FOOD_TYPES)
        qty = round(random.uniform(5, 50), 1)
        city = random.choice(CITIES)
        hours = random.randint(2, 12)
        donor = random.choice(DONORS)

        result = coordinator.submit_donation(
            donor_id=donor, food_type=food,
            quantity_kg=qty, city=city,
            expiry_hours=hours, token=token
        )
        if result["success"]:
            donation_ids.append(result["donation_id"])
            step("📦", f"Donation {result['donation_id']}: {qty}kg {food} ({city}) → Worker {result['worker_id']}")
        time.sleep(0.05)

    # ── 6. Match Some Donations ──
    banner("🤝 Matching Donations to Recipients")
    for i, did in enumerate(donation_ids[:5]):
        recipient = RECIPIENTS[i % len(RECIPIENTS)]
        result = coordinator.match_donation(did, recipient)
        if result["success"]:
            step("✅", f"Matched {did} → {recipient}")
        time.sleep(0.05)

    # ── 7. Message Queue Demo ──
    banner("📨 IPC Message Queue")
    step("📤", "Enqueuing HIGH priority donation task...")
    coordinator.mq.enqueue(
        {"donation_id": "TEST-001", "priority_override": "HIGH"},
        msg_type="URGENT_DONATION",
        priority="HIGH"
    )
    step("📊", f"Queue size: {coordinator.mq.size()} | Stats: {coordinator.mq.get_stats()}")

    # ── 8. Fault Tolerance Demo ──
    banner("🔴 Fault Tolerance — Bully Election Demo")
    step("💥", "Simulating primary coordinator failure...")
    step("🗳️", "Challenger Node (ID=3) initiating Bully Election...")
    result = coordinator.initiate_election(challenger_id=3)
    step("👑", f"Election result: {result}")

    step("💥", "Simulating Worker 2 (Mumbai) failure...")
    coordinator.workers[2]["status"] = "failed"
    coordinator.workers[2]["last_seen"] = 0
    time.sleep(0.5)
    step("♻️", "Coordinator detected failure — reassigning Mumbai tasks...")
    coordinator.deregister_worker(2)
    step("✅", f"Active workers: {[w for w,d in coordinator.workers.items() if d['status']=='active']}")

    # ── 9. Replication Stats ──
    banner("🔁 Replication Status")
    rep_stats = coordinator.replication.get_stats()
    for k, v in rep_stats.items():
        step("📊", f"{k}: {v}")

    # ── 10. Security Report ──
    banner("🔐 Security Report")
    sec_report = coordinator.security.get_security_report()
    step("🛡️", f"Active tokens: {sec_report['active_tokens']}")
    step("📋", f"Audit events: {sec_report['total_audit_events']}")
    step("⚙️", f"Mitigations: {len(sec_report['mitigations'])} active")

    # ── 11. Performance Evaluation ──
    banner("📈 Performance Evaluation")
    evaluator = PerformanceEvaluator()

    step("⏱️", "Running latency benchmark (50 requests)...")
    latency = evaluator.run_latency_benchmark(coordinator, num_requests=50)
    step("📊", f"Mean: {latency['mean_ms']}ms | P95: {latency['p95_ms']}ms")

    step("🚀", "Running throughput benchmark (5s)...")
    throughput = evaluator.run_throughput_benchmark(coordinator, duration_seconds=5)
    step("📊", f"Avg RPS: {throughput['avg_rps']} | Peak: {throughput['peak_rps']}")

    step("📈", "Scalability test...")
    scale = evaluator.run_scalability_test(coordinator)
    for config, metrics in scale.items():
        step("📊", f"{config}: {metrics['mean_latency_ms']}ms avg latency")

    # ── 12. Final Status ──
    banner("📋 Final System Status")
    status = coordinator.get_status()
    step("📊", f"Total donations: {status['stats']['total_donations']}")
    step("✅", f"Matched: {status['stats']['total_matched']}")
    step("⚠️", f"Expired: {status['stats']['total_expired']}")
    step("⚙️", f"Active workers: {status['active_workers']}")

    banner("✅ Demo Complete — Platform Operating Normally")
    print(f"\n{Fore.CYAN}💡 Start the web dashboard:{Style.RESET_ALL}")
    print("   python src/client/dashboard.py → http://localhost:8080\n")


if __name__ == "__main__":
    main()
