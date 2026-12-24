import unittest
from collections import Counter
from unittest.mock import Mock

from binnacle_client.benchmark import plan_publishers, describe_load, run_publisher


class BenchmarkLoadTests(unittest.TestCase):
    def test_equal_message_counts_disguise_payload_skew(self):
        uniform = plan_publishers(8, 32, 64)
        skewed = plan_publishers(8, 32, 64, hot_size=8192)
        a, b = describe_load(uniform), describe_load(skewed)
        self.assertEqual(a["messages"], b["messages"])
        self.assertEqual(b["message_max_to_mean"], 1.0)
        self.assertEqual(b["payload_bytes"], 32 * (8192 + 7 * 64))
        self.assertAlmostEqual(b["byte_max_to_mean"], 8 * 8192 / (8192 + 7 * 64))
        self.assertEqual(a["byte_max_to_mean"], 1.0)

    def test_actual_calls_match_the_plan_and_partial_failure(self):
        plans = plan_publishers(3, 4, 16, hot_size=512)
        calls = Counter()
        def fake(**kwargs):
            client = Mock()
            def publish(topic, payload, qos):
                self.assertEqual(qos, 0)
                calls[topic, len(payload)] += 1
                if topic == "bench/worker/0" and calls[topic, len(payload)] == 3:
                    raise OSError("connection lost")
            client.publish.side_effect = publish
            return client
        result = [run_publisher(p, "localhost", 1883, factory=fake) for p in plans]
        self.assertEqual([(r.completed, r.payload_bytes) for r in result], [(2, 1024), (4, 64), (4, 64)])
        self.assertIn("connection lost", result[0].error)
        self.assertEqual(calls["bench/worker/0", 512], 3)
        self.assertEqual(calls["bench/worker/1", 16], 4)

    def test_bounds_and_zero_work(self):
        for args in ((0, 1, 1), (2, -1, 1), (2, 1, -1), (True, 1, 1), (2, 1, 1, 1<<24), (256, 1_000_000, 128)):
            with self.subTest(args=args), self.assertRaises(ValueError):
                plan_publishers(*args)
        self.assertIsNone(describe_load(plan_publishers(2, 0, 32))["byte_max_to_mean"])
        self.assertIsNone(describe_load(plan_publishers(2, 3, 0))["byte_max_to_mean"])

if __name__ == "__main__":
    unittest.main()
