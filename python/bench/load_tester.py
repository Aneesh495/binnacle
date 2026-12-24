"""Binnacle MQTT benchmark: vary one publisher's payload at fixed counts."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import time

from binnacle_client.benchmark import describe_load, describe_results, plan_publishers, run_publisher


def run_benchmark(host, port, clients, messages_per_client, payload_size,
                  hot_size=None, dry_run=False):
    plans = plan_publishers(clients, messages_per_client, payload_size, hot_size)
    plan = describe_load(plans)
    print("[Bench] Planned workload: " + json.dumps(plan, sort_keys=True))
    if dry_run:
        return 0
    print(f"[Bench] Starting benchmark against {host}:{port}")
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=clients) as pool:
        results = list(pool.map(lambda p: run_publisher(p, host, port), plans))
    elapsed = time.perf_counter() - start
    all_latencies = sorted(l for r in results for l in r.latencies_us)
    total_count = sum(r.completed for r in results)
    total_bytes = sum(r.payload_bytes for r in results)
    print("\n[Bench Results: completed local QoS 0 publish calls]")
    for p, r in zip(plans, results):
        print(f"  Worker {p.worker}: {r.completed}/{p.messages} calls, {r.payload_bytes} payload bytes"
              + (f" (error: {r.error})" if r.error else ""))
    print(f"  Total published: {total_count}/{plan['messages']} messages")
    print("  Local attempt accounting: "+json.dumps(describe_results(plans,results),sort_keys=True))
    print(f"  Payload bytes: {total_bytes}/{plan['payload_bytes']}")
    print(f"  Elapsed wall time: {elapsed:.3f} s")
    if elapsed:
        print(f"  Throughput: {total_count / elapsed:.1f} msgs/sec, {total_bytes / elapsed:.1f} payload bytes/sec")
    if all_latencies:
        for percentile in (50, 95, 99):
            value = all_latencies[min(len(all_latencies)-1, len(all_latencies) * percentile // 100)]
            print(f"  p{percentile} local publish latency: {value:.1f} us")
    return 1 if any(r.error is not None for r in results) or total_count != plan["messages"] else 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=1883)
    parser.add_argument("--clients", type=int, default=4)
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--size", type=int, default=128)
    parser.add_argument("--hot-publisher-size", type=int, help="payload size for worker 0 only")
    parser.add_argument("--dry-run", action="store_true", help="print exact plan without connecting")
    args = parser.parse_args()
    try:
        raise SystemExit(run_benchmark(args.host, args.port, args.clients, args.count,
                                       args.size, args.hot_publisher_size, args.dry_run))
    except ValueError as error:
        parser.error(str(error))
