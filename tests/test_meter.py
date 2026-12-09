"""flowmeter 的单元测试：只用标准库 unittest，命令行即可跑。

    python -m unittest discover -s tests -v
"""

from __future__ import annotations

import os
import sys
import unittest

# 允许在仓库根目录直接跑 unittest（不依赖 pip install -e）
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from flowmeter import LatencyMeter, MeteredNode, format_snapshot  # noqa: E402


class FakeClock:
    """可手动推进的纳秒时钟，让延迟数值完全确定。"""

    def __init__(self) -> None:
        self.now = 0

    def __call__(self) -> int:
        return self.now


class FakeNode:
    """最小化的假节点：行为对齐 dora Node 的取事件/发输出两个入口。"""

    def __init__(self, events):
        self._events = list(events)
        self.outputs = {}
        self.logs = []

    def __iter__(self):
        return self

    def __next__(self):
        if not self._events:
            raise StopIteration
        return self._events.pop(0)

    def next(self, timeout=None):
        try:
            return next(self)
        except StopIteration:
            return None

    def send_output(self, output_id, data, metadata=None):
        self.outputs.setdefault(output_id, []).append(data)

    def log_info(self, message):
        self.logs.append(message)


def input_event(input_id="image"):
    return {"type": "INPUT", "id": input_id, "value": [0], "metadata": {}}


class TestRingAndPercentile(unittest.TestCase):
    def test_capacity_must_be_positive(self):
        with self.assertRaises(ValueError):
            LatencyMeter(capacity=0)

    def test_percentiles_use_nearest_rank(self):
        clock = FakeClock()
        meter = LatencyMeter(capacity=64, clock=clock)
        # 依次制造 1..10 ms 的样本，期望 p50=5、p95=10、p99=10
        for ms in range(1, 11):
            clock.now = ms * 1_000_000
            meter.begin_event("image")
            clock.now = ms * 1_000_000 + ms * 1_000_000
            meter.record_send("out")

        stats = meter.snapshot()["inputs"]["image"]
        self.assertEqual(stats["count"], 10)
        self.assertAlmostEqual(stats["p50_ms"], 5.0, places=6)
        self.assertAlmostEqual(stats["p95_ms"], 10.0, places=6)
        self.assertAlmostEqual(stats["p99_ms"], 10.0, places=6)
        self.assertAlmostEqual(stats["max_ms"], 10.0, places=6)
        self.assertAlmostEqual(stats["mean_ms"], 5.5, places=6)

    def test_ring_keeps_latest_samples(self):
        clock = FakeClock()
        meter = LatencyMeter(capacity=3, clock=clock)
        for ms in range(1, 7):
            clock.now = ms * 1_000_000
            meter.begin_event("image")
            clock.now = ms * 1_000_000 + 1_000_000
            meter.record_send("out")

        snap = meter.snapshot()
        self.assertEqual(snap["events"], 6)
        self.assertEqual(snap["sampled"], 3)  # 缓冲有界，只留最近 3 条
        self.assertEqual(snap["capacity"], 3)
        # 保留的是 4/5/6 三条，均值必须是 1 ms 而不是全部样本的 1 ms 之外的漂移
        self.assertAlmostEqual(snap["inputs"]["image"]["mean_ms"], 1.0, places=6)


class TestPairing(unittest.TestCase):
    def test_send_settles_open_event(self):
        clock = FakeClock()
        meter = LatencyMeter(clock=clock)
        meter.begin_event("image")
        clock.now = 2_500_000
        meter.record_send("rgb")
        snap = meter.snapshot()
        self.assertEqual(snap["sampled"], 1)
        self.assertAlmostEqual(snap["inputs"]["image"]["p50_ms"], 2.5, places=6)
        self.assertEqual(snap["outputs"]["rgb"]["count"], 1)

    def test_unsolicited_send_is_counted_but_not_timed(self):
        clock = FakeClock()
        meter = LatencyMeter(clock=clock)
        meter.record_send("heartbeat")  # 没有打开的事件窗口
        snap = meter.snapshot()
        self.assertEqual(snap["unsolicited"], 1)
        self.assertEqual(snap["sampled"], 0)
        self.assertEqual(snap["outputs"]["heartbeat"]["count"], 1)

    def test_stalled_event_keeps_sample(self):
        clock = FakeClock()
        meter = LatencyMeter(clock=clock)
        meter.begin_event("image")     # 这个事件没有产出任何输出
        clock.now = 4_000_000
        meter.begin_event("image")     # 下一个事件到来，前一个窗口过期
        clock.now = 5_000_000
        meter.record_send("out")

        snap = meter.snapshot()
        self.assertEqual(snap["stalled"], 1)
        self.assertEqual(snap["sampled"], 2)  # 过期事件的耗时同样进入样本
        self.assertAlmostEqual(snap["inputs"]["image"]["max_ms"], 4.0, places=6)

    def test_only_first_send_settles_latency(self):
        clock = FakeClock()
        meter = LatencyMeter(clock=clock)
        meter.begin_event("image")
        clock.now = 1_000_000
        meter.record_send("a")
        clock.now = 9_000_000
        meter.record_send("b")  # 同一事件里的第二次发送只计频次

        snap = meter.snapshot()
        self.assertEqual(snap["sampled"], 1)
        self.assertAlmostEqual(snap["inputs"]["image"]["p50_ms"], 1.0, places=6)
        self.assertEqual(snap["outputs"]["a"]["count"], 1)
        self.assertEqual(snap["outputs"]["b"]["count"], 1)

    def test_reset_clears_everything(self):
        clock = FakeClock()
        meter = LatencyMeter(clock=clock)
        meter.begin_event("image")
        clock.now = 1_000_000
        meter.record_send("out")
        meter.reset()
        snap = meter.snapshot()
        self.assertEqual((snap["events"], snap["sampled"], snap["outputs"]), (0, 0, {}))


class TestMeteredNode(unittest.TestCase):
    def test_iteration_and_output_passthrough(self):
        node = FakeNode([input_event("image"), input_event("image"), {"type": "STOP"}])
        metered = MeteredNode(node)
        for event in metered:
            if event["type"] == "INPUT":
                metered.send_output("result", event["id"])

        snap = metered.snapshot()
        self.assertEqual(snap["events"], 2)  # STOP 不计入事件数
        self.assertEqual(snap["inputs"]["image"]["count"], 2)
        self.assertEqual(node.outputs["result"], ["image", "image"])

    def test_next_none_is_not_counted(self):
        node = FakeNode([])
        metered = MeteredNode(node)
        self.assertIsNone(metered.next(timeout=0.01))
        self.assertEqual(metered.snapshot()["events"], 0)

    def test_unknown_attributes_are_forwarded(self):
        node = FakeNode([])
        metered = MeteredNode(node)
        metered.log_info("hello")
        self.assertEqual(node.logs, ["hello"])
        self.assertIs(metered.outputs, node.outputs)

    def test_report_every_triggers_logging(self):
        node = FakeNode([input_event() for _ in range(3)] + [{"type": "STOP"}])
        metered = MeteredNode(node, report_every=2)
        with self.assertLogs("flowmeter", level="INFO") as captured:
            for event in metered:
                if event["type"] == "INPUT":
                    metered.send_output("out", event["value"])
        self.assertEqual(len(captured.records), 1)  # 3 个事件只触发 1 次（第 2 个）

    def test_report_renders_both_tables(self):
        node = FakeNode([input_event("image")])
        metered = MeteredNode(node)
        for event in metered:
            if event["type"] == "INPUT":
                metered.send_output("rgb_frame", event["value"])

        text = metered.report()
        self.assertIn("image", text)
        self.assertIn("p95(ms)", text)
        self.assertIn("rgb_frame", text)
        self.assertNotIn("{", text)  # 断言没有残留未格式化的占位符


class TestFormatSnapshot(unittest.TestCase):
    def test_empty_snapshot_is_still_renderable(self):
        text = format_snapshot(
            {
                "window_s": 0.0,
                "events": 0,
                "sampled": 0,
                "capacity": 8,
                "stalled": 0,
                "unsolicited": 0,
                "inputs": {},
                "outputs": {},
            }
        )
        self.assertIn("无样本", text)


if __name__ == "__main__":
    unittest.main()
