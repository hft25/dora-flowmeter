"""演示：三段流水线上，如何用 FlowMeter 一眼看出瓶颈段。

这是一个**离线回放**演示：真实 dora 数据流里三段节点是不同进程、由守护进程
用共享内存/zenoh 串起来的；这里把每段节点的"取事件 → 处理 → 发输出"循环
单独回放一遍，用各自的 p50/p95 判断谁在拖后腿。换成真节点时，业务代码不变，
只要把 ``Node()`` 换成 ``MeteredNode(Node())``。

跑法：``python examples/pipeline_demo.py``
"""

from __future__ import annotations

import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from flowmeter import MeteredNode  # noqa: E402

EVENTS = 800


class FakeNode:
    """最小化的假节点，接口对齐 dora 的 Node（取事件 / 发输出）。"""

    def __init__(self, events):
        self._events = list(events)

    def __iter__(self):
        return self

    def __next__(self):
        if not self._events:
            raise StopIteration
        return self._events.pop(0)

    def send_output(self, output_id, data, metadata=None):
        return None

    def log_info(self, message):
        return None


def make_events(n: int, input_id: str = "tick"):
    return [
        {"type": "INPUT", "id": input_id, "value": [i], "metadata": {"seq": i}}
        for i in range(n)
    ] + [{"type": "STOP"}]


def run_stage(name: str, work_ms: float, n: int = EVENTS):
    """回放一段节点：每个事件模拟 work_ms 的处理耗时，然后发一个输出。"""
    node = MeteredNode(FakeNode(make_events(n)))
    for event in node:
        if event["type"] != "INPUT":
            break
        if work_ms:
            time.sleep(work_ms)
        node.send_output("out", event["value"])
    return name, work_ms, node.snapshot()


def main() -> None:
    stages = [
        # 名字, 每事件模拟耗时(ms) —— 三段分别模拟：轻量转发 / 慢算子 / 轻量消费
        ("sender", 0.0002),
        ("transformer", 0.0009),
        ("receiver", 0.0002),
    ]

    results = [run_stage(name, work) for name, work in stages]

    print(f"三段流水线离线回放，每段 {EVENTS} 个事件\n")
    print(f"{'节点':<14}{'模拟耗时(ms)':>14}{'p50(ms)':>12}{'p95(ms)':>12}{'p99(ms)':>12}")
    print("-" * 66)
    slowest = None
    for name, work_ms, snap in results:
        stats = snap["inputs"]["tick"]
        print(
            f"{name:<14}{work_ms:>14.4f}{stats['p50_ms']:>12.4f}"
            f"{stats['p95_ms']:>12.4f}{stats['p99_ms']:>12.4f}"
        )
        if slowest is None or stats["p95_ms"] > slowest[1]:
            slowest = (name, stats["p95_ms"])

    print("-" * 66)
    print(f"瓶颈段：{slowest[0]}（p95 = {slowest[1]:.4f} ms）")
    print("结论：三段代码、耗时才毫秒级，肉眼和总耗时都分不出来；")
    print("      按输入端口聚合的 p95 一出来，慢在谁身上就一目了然。\n")

    print("—— transformer 节点的完整报告 ——")
    for name, _work, snap in results:
        if name == "transformer":
            from flowmeter import format_snapshot

            print(format_snapshot(snap))


if __name__ == "__main__":
    main()
