"""Controlled synthetic publisher workloads, with measured local sends."""
from dataclasses import dataclass
import time
from typing import List, Optional

from .client import BinnacleClient

MAX_PAYLOAD = 1024 * 1024


@dataclass(frozen=True)
class PublisherPlan:
    worker: int
    messages: int
    size: int


@dataclass
class PublisherResult:
    completed: int
    payload_bytes: int
    latencies_us: List[float]
    error: Optional[str] = None
    attempted: int = 0
    failed_elapsed_us: Optional[float] = None


def plan_publishers(clients, messages, size, hot_size=None):
    """Keep identical message counts while varying one publisher's work."""
    limits = ((clients, 1, 256), (messages, 0, 1_000_000), (size, 0, MAX_PAYLOAD))
    if hot_size is not None:
        limits += ((hot_size, 0, MAX_PAYLOAD),)
    if any(type(value) is not int or not low <= value <= high for value, low, high in limits):
        raise ValueError("invalid benchmark clients, message count or payload size")
    if clients * messages > 2_000_000:
        raise ValueError("benchmark exceeds two million local latency samples")
    return [PublisherPlan(i, messages, hot_size if i == 0 and hot_size is not None else size)
            for i in range(clients)]


def describe_load(plans):
    messages = [p.messages for p in plans]
    sizes = [p.messages * p.size for p in plans]
    def imbalance(values):
        total = sum(values)
        return max(values) * len(values) / total if total else None
    return {"publishers": len(plans), "messages": sum(messages), "payload_bytes": sum(sizes),
            "message_max_to_mean": imbalance(messages), "byte_max_to_mean": imbalance(sizes),
            "workers": [{"worker": p.worker, "messages": p.messages, "payload_bytes": p.messages * p.size}
                        for p in plans]}


def run_publisher(plan, host, port, factory=BinnacleClient):
    """Count completed local QoS 0 calls, not broker acknowledgments."""
    client = factory(client_id=f"bench-worker-{plan.worker}", host=host, port=port)
    result = PublisherResult(0, 0, [])
    try:
        client.connect()
        payload = b"X" * plan.size
        topic = f"bench/worker/{plan.worker}"
        for _ in range(plan.messages):
            start = time.perf_counter()
            result.attempted += 1
            try:
                client.publish(topic, payload, qos=0)
            except Exception:
                result.failed_elapsed_us=(time.perf_counter()-start)*1e6
                raise
            result.latencies_us.append((time.perf_counter() - start) * 1e6)
            result.completed += 1
            result.payload_bytes += plan.size
    except Exception as error:
        result.error = str(error)
    finally:
        try:
            client.disconnect()
        except Exception as error:
            if result.error is None:
                result.error = str(error)
    return result

def describe_results(plans,results):
    """Account for observed unsuccessful attempts without inventing delivery.

    Failed calls are terminal local failures, not confirmed delivery or a
    completed-success latency. Unattempted planned calls have no measured
    duration and are excluded rather than counted as zero.
    """
    if len(plans)!=len(results):
        raise ValueError("benchmark result count differs from plan")
    for p,r in zip(plans,results):
        if not 0<=r.completed<=r.attempted<=p.messages or r.completed!=len(r.latencies_us) or (
                r.attempted-r.completed!=int(r.failed_elapsed_us is not None)):
            raise ValueError("inconsistent benchmark observation")
    planned=sum(p.messages for p in plans)
    successful=[value for r in results for value in r.latencies_us]
    failed=[r.failed_elapsed_us for r in results if r.failed_elapsed_us is not None]
    attempted=sum(r.attempted for r in results)
    completed=len(successful)
    return {"planned":planned,"attempted":attempted,"completed":completed,"failed":len(failed),
            "not_attempted":planned-attempted,"completion_fraction":completed/planned if planned else None,
            "success_mean_us":sum(successful)/completed if completed else None,
            "failed_attempt_us":sum(failed),"observed_attempt_us":sum(successful)+sum(failed)}
