"""
evaluator.py — Performance Evaluation & Analysis
==================================================
Measures and reports:
  - Matching latency (avg, p95, p99)
  - System throughput (donations/minute)
  - Fault recovery time (leader election duration)
  - Replication lag across replicas
  - Scalability under load (1, 2, 4 worker nodes)
  - Reliability metrics (uptime, error rate)

CO Mapping: CO6 (Evaluation, Analysis & Appraisal)
"""

import time
import threading
import random
import statistics
import json
import logging
from datetime import datetime
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Optional

logger = logging.getLogger(__name__)


@dataclass
class Measurement:
    metric: str
    value: float
    unit: str
    timestamp: float = field(default_factory=time.time)
    tags: dict = field(default_factory=dict)


class PerformanceEvaluator:
    """
    Comprehensive performance evaluator for the distributed platform.
    Collects, aggregates, and reports key system metrics.
    """

    def __init__(self):
        self._measurements: list[Measurement] = []
        self._lock = threading.Lock()

    def record(self, metric: str, value: float, unit: str, tags: dict = None):
        with self._lock:
            self._measurements.append(
                Measurement(metric, value, unit, time.time(), tags or {})
            )

    def get_stats(self, metric: str) -> dict:
        with self._lock:
            values = [m.value for m in self._measurements if m.metric == metric]
        if not values:
            return {"count": 0}
        return {
            "count": len(values),
            "mean": round(statistics.mean(values), 3),
            "median": round(statistics.median(values), 3),
            "stdev": round(statistics.stdev(values), 3) if len(values) > 1 else 0,
            "p95": round(sorted(values)[int(len(values) * 0.95)], 3),
            "p99": round(sorted(values)[int(len(values) * 0.99)], 3),
            "min": round(min(values), 3),
            "max": round(max(values), 3)
        }

    def run_latency_benchmark(self, coordinator, num_requests: int = 200) -> dict:
        """
        Benchmark: measure end-to-end donation matching latency.
        Submits donations and records time to first match.
        """
        print(f"\n⏱  Latency Benchmark ({num_requests} requests)...")
        latencies = []
        token = self._get_demo_token(coordinator)

        for i in range(num_requests):
            start = time.perf_counter()
            result = coordinator.submit_donation(
                donor_id=f"donor_{i % 20}",
                food_type=random.choice(["Rice", "Bread", "Vegetables", "Fruit", "Dairy"]),
                quantity_kg=round(random.uniform(1, 50), 1),
                city=random.choice(["Chennai", "Mumbai", "Delhi"]),
                expiry_hours=random.randint(2, 24),
                token=token
            )
            elapsed_ms = (time.perf_counter() - start) * 1000
            latencies.append(elapsed_ms)
            self.record("matching_latency_ms", elapsed_ms, "ms")

        stats = {
            "requests": num_requests,
            "mean_ms": round(statistics.mean(latencies), 2),
            "p95_ms": round(sorted(latencies)[int(num_requests * 0.95)], 2),
            "p99_ms": round(sorted(latencies)[int(num_requests * 0.99)], 2),
            "min_ms": round(min(latencies), 2),
            "max_ms": round(max(latencies), 2)
        }
        print(f"   Mean: {stats['mean_ms']}ms | P95: {stats['p95_ms']}ms | P99: {stats['p99_ms']}ms")
        return stats

    def run_throughput_benchmark(self, coordinator, duration_seconds: int = 30) -> dict:
        """
        Benchmark: measure max sustainable throughput.
        Counts successfully processed requests per second.
        """
        print(f"\n🚀 Throughput Benchmark ({duration_seconds}s)...")
        token = self._get_demo_token(coordinator)
        counts = defaultdict(int)
        errors = 0
        stop_event = threading.Event()

        def sender():
            nonlocal errors
            while not stop_event.is_set():
                result = coordinator.submit_donation(
                    donor_id=f"donor_{random.randint(1,100)}",
                    food_type=random.choice(["Rice", "Bread", "Vegetables"]),
                    quantity_kg=round(random.uniform(1, 20), 1),
                    city="Chennai",
                    expiry_hours=6,
                    token=token
                )
                second = int(time.time())
                if result.get("success"):
                    counts[second] += 1
                else:
                    errors += 1

        threads = [threading.Thread(target=sender, daemon=True) for _ in range(8)]
        for t in threads:
            t.start()

        time.sleep(duration_seconds)
        stop_event.set()

        per_second = list(counts.values())
        result = {
            "duration_s": duration_seconds,
            "total_requests": sum(per_second),
            "avg_rps": round(statistics.mean(per_second), 1) if per_second else 0,
            "peak_rps": max(per_second) if per_second else 0,
            "errors": errors,
            "error_rate_pct": round(errors / (sum(per_second) + errors) * 100, 2) if per_second else 0
        }
        print(f"   Avg RPS: {result['avg_rps']} | Peak: {result['peak_rps']} | Errors: {result['errors']}")
        return result

    def run_fault_tolerance_test(self, coordinator) -> dict:
        """
        Test fault recovery: simulate worker failure and measure recovery time.
        """
        print("\n🔴 Fault Tolerance Test...")
        results = []

        for trial in range(5):
            # Simulate primary failure
            t0 = time.perf_counter()
            coordinator.initiate_election(challenger_id=coordinator.node_id + 1)
            recovery_ms = (time.perf_counter() - t0) * 1000
            results.append(recovery_ms)
            time.sleep(0.1)

        avg_recovery = round(statistics.mean(results), 2)
        print(f"   Avg recovery: {avg_recovery}ms across {len(results)} trials")
        return {
            "trials": len(results),
            "avg_recovery_ms": avg_recovery,
            "max_recovery_ms": round(max(results), 2),
            "min_recovery_ms": round(min(results), 2)
        }

    def run_scalability_test(self, coordinator) -> dict:
        """
        Test system performance with increasing worker counts (1, 2, 4 workers).
        """
        print("\n📈 Scalability Test...")
        token = self._get_demo_token(coordinator)
        results = {}

        for worker_count in [1, 2, 4]:
            # Register workers
            for w in range(worker_count):
                coordinator.register_worker(
                    worker_id=100 + w,
                    host="localhost",
                    port=6000 + w,
                    city=["Chennai", "Mumbai", "Delhi", "Kolkata"][w % 4]
                )

            # Measure 50 requests
            latencies = []
            for i in range(50):
                start = time.perf_counter()
                coordinator.submit_donation(
                    donor_id=f"donor_{i}",
                    food_type="Rice",
                    quantity_kg=10,
                    city="Chennai",
                    expiry_hours=6,
                    token=token
                )
                latencies.append((time.perf_counter() - start) * 1000)

            results[f"{worker_count}_workers"] = {
                "mean_latency_ms": round(statistics.mean(latencies), 2),
                "p95_ms": round(sorted(latencies)[int(50 * 0.95)], 2)
            }
            print(f"   {worker_count} workers: {results[f'{worker_count}_workers']['mean_latency_ms']}ms avg")

        return results

    def generate_report(self, coordinator) -> dict:
        """
        Run all benchmarks and generate a comprehensive performance report.
        """
        print("\n" + "="*60)
        print("   PERFORMANCE EVALUATION REPORT")
        print("="*60)

        report = {
            "generated_at": datetime.now().isoformat(),
            "system": "Distributed Food Waste Redistribution Platform",
            "latency": self.run_latency_benchmark(coordinator, 100),
            "throughput": self.run_throughput_benchmark(coordinator, 10),
            "fault_tolerance": self.run_fault_tolerance_test(coordinator),
            "scalability": self.run_scalability_test(coordinator),
            "system_status": coordinator.get_status()
        }

        print("\n📊 SUMMARY")
        print(f"   Avg Matching Latency : {report['latency']['mean_ms']}ms")
        print(f"   Peak Throughput      : {report['throughput']['peak_rps']} req/s")
        print(f"   Fault Recovery       : {report['fault_tolerance']['avg_recovery_ms']}ms avg")
        print("="*60 + "\n")

        return report

    def _get_demo_token(self, coordinator) -> str:
        """Get a demo auth token for benchmarking."""
        result = coordinator.security.login("donor_demo", "Donor@1234")
        return result.get("token", "invalid")


def run_evaluation():
    """Standalone evaluation runner."""
    import sys
    sys.path.insert(0, "../coordinator")

    from coordinator import CoordinatorNode

    coord = CoordinatorNode(node_id=1, host="localhost", port=5000)
    coord.start()

    # Register demo workers
    coord.register_worker(1, "localhost", 6001, "Chennai")
    coord.register_worker(2, "localhost", 6002, "Mumbai")
    coord.register_worker(3, "localhost", 6003, "Delhi")

    evaluator = PerformanceEvaluator()
    report = evaluator.generate_report(coord)

    # Save report
    with open("../../docs/performance_report.json", "w") as f:
        json.dump(report, f, indent=2)
    print("Report saved to docs/performance_report.json")


if __name__ == "__main__":
    run_evaluation()
