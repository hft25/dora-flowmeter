"""开销基准：量化"每事件计量"到底要花多少钱。

不依赖任何三方包，直接 ``python bench/overhead.py`` 跑。

对比三组（每组取 5 轮里最快的一轮，避免机器抖动影响）：

1. **空转**：只跑循环本身，作为地板；
2. **手工埋点**：最常见的写法，每事件两次 ``perf_counter_ns`` + 一次 list.append；
3. **FlowMeter**：``begin_event`` + ``record_send``（含环形缓冲写入与输出计数）。

结论口径：FlowMeter 相对"空转"的差值，才是它净加在热路径上的成本。
"""

from __future__ import annotations

import os
import statistics
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from flowmeter import LatencyMeter  # noqa: E402

ROUNDS = 5


def _per_event_us(elapsed_s: float, n: int) -> float:
    return elapsed_s / n * 1e6


def bench_empty(n: int) -> float:
    best = float("inf")
    for _ in range(ROUNDS):
        sink = 0
        t0 = time.perf_counter()
        for i in range(n):
            sink += i
        best = min(best, time.perf_counter() - t0)
    return _per_event_us(best, n)


def bench_manual(n: int) -> float:
    """手工埋点：两次取时钟 + append，等价于用户今天自己写的代码。"""
    best = float("inf")
    for _ in range(ROUNDS):
        clock = time.perf_counter_ns
        samples = []
        t0 = time.perf_counter()
        for _ in range(n):
            start = clock()
            samples.append(clock() - start)
        best = min(best, time.perf_counter() - t0)
    return _per_event_us(best, n)


def bench_metered(n: int) -> float:
    best = float("inf")
    for _ in range(ROUNDS):
        meter = LatencyMeter()
        t0 = time.perf_counter()
        for _ in range(n):
            meter.begin_event("image")
            meter.record_send("out")
        best = min(best, time.perf_counter() - t0)
    return _per_event_us(best, n)


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 200_000
    empty = bench_empty(n)
    manual = bench_manual(n)
    metered = bench_metered(n)
    # 手工埋点同样要付两次取时钟的钱，用它做基准更能说明"额外的封装成本"
    overhead = metered - manual
    ceiling = 1e6 / metered if metered else 0.0

    print(f"Python {sys.version.split()[0]} | 每项 {n:,} 事件 × {ROUNDS} 轮取最优\n")
    print(f"{'方案':<28}{'每事件(us)':>12}{'相对手工':>12}")
    print("-" * 52)
    print(f"{'空转（地板）':<28}{empty:>12.4f}{'-':>12}")
    print(f"{'手工埋点（两次时钟+append）':<28}{manual:>12.4f}{'1.00x':>12}")
    print(f"{'FlowMeter（begin+record_send）':<28}{metered:>12.4f}"
          f"{metered / manual if manual else 0:>11.2f}x")
    print("-" * 52)
    print(f"FlowMeter 相对手工埋点的额外成本：{overhead:+.4f} us/事件")
    print(f"纯计量路径吞吐上限：约 {ceiling / 1e4:.1f} 万事件/秒")
    print(f"（含环形缓冲写入与输出计数，尚未包含业务本身耗时）")


if __name__ == "__main__":
    main()
