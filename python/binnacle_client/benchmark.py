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
            client.publish(topic, payload, qos=0)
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
