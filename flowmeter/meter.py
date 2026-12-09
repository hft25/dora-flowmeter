"""事件级延迟计量的核心实现。

三条设计约束决定了这里的实现形态，任何改动都应先回到这三条：

1. **零依赖**：机器人数据流的运行时往往跑在受控环境里，多一个三方包就多一份
   供应链与版本冲突风险，因此只用标准库。
2. **内存有界**：一个节点可能连续运行数小时（真机常驻），统计样本必须落在
   固定容量的环形缓冲里，不能随事件数线性增长。
3. **采集路径极短**：计量代码处在"每个事件都走一遍"的热路径上，任何多余的
   对象分配都会被放大成端到端抖动。所以样本只存 ``(输入端口, 纳秒耗时)``
   这个朴素元组，分位数全部推迟到 :meth:`LatencyMeter.snapshot` 时再算。
"""

from __future__ import annotations

import time
from typing import Any, Callable, Dict, List, Optional, Tuple

__all__ = ["LatencyMeter", "_Ring"]


class _Ring:
    """固定容量的环形缓冲：写满后覆盖最旧的样本，读取时按时间顺序还原。

    用预分配 list + 写指针实现，避免 deque 的块分配与 list 的反复扩容；
    ``snapshot()`` 只在真正需要出报告时调用，不影响热路径。
    """

    __slots__ = ("_slots", "_head", "_size")

    def __init__(self, capacity: int) -> None:
        if capacity < 1:
            raise ValueError(f"capacity 必须 >= 1，收到 {capacity!r}")
        self._slots: List[Any] = [None] * capacity
        self._head = 0
        self._size = 0

    def append(self, item: Any) -> None:
        self._slots[self._head] = item
        self._head += 1
        if self._head == len(self._slots):  # 回绕：用 if 而不是 %，省一次取模
            self._head = 0
        if self._size < len(self._slots):
            self._size += 1

    def __len__(self) -> int:
        return self._size

    @property
    def capacity(self) -> int:
        return len(self._slots)

    def snapshot(self) -> List[Any]:
        """按写入顺序返回当前样本的浅拷贝。"""
        cap = len(self._slots)
        if self._size < cap:
            return self._slots[: self._size]
        head = self._head
        return self._slots[head:] + self._slots[:head]


def _percentile(sorted_values: List[float], q: float) -> float:
    """最近秩法（nearest-rank）分位数，q ∈ (0, 1]。

    选最近秩而不是线性插值，是因为延迟分布看重"真实的第 95 个样本有多慢"，
    插值出来的数字在运维口径里反而不好对账。
    """
    if not sorted_values:
        return 0.0
    n = len(sorted_values)
    rank = max(1, int(-(-q * n // 1)))  # ceil(q * n)，整数运算避免浮点误差
    return sorted_values[min(rank, n) - 1]


class LatencyMeter:
    """计量"事件进来到输出发出"的耗时，并按输入端口聚合。

    归属规则（这是本模块唯一需要理解的概念）：

    * ``begin_event(input_id)`` 打开一个处理窗口，起点取当前时钟；
    * ``record_send(output_id)`` 把"当前窗口已流逝的时间"记为一条样本，
      并关闭窗口——一个事件发多个输出时，只认第一次发送的耗时（它代表
      "这个事件被处理完的时刻"），后续发送只计入输出频次；
    * 下一个事件到来时窗口仍然开着，说明上一个事件没产出任何输出就过期了，
      该窗口记为 ``stalled``（"输入没被消费完"的可见信号），样本照样保留，
      让长尾能显示在 p99 上；
    * 没有打开窗口时发生的发送（例如节点启动阶段主动广播）记为
      ``unsolicited``，只计入输出频次。

    Args:
        capacity: 样本缓冲容量，默认 8192 条（约 300KB 内存量级）。
        clock: 返回单调递增纳秒数的函数，默认 ``time.perf_counter_ns``；
            注入自定义时钟便于在测试里得到确定性结果。
    """

    def __init__(
        self,
        capacity: int = 8192,
        clock: Optional[Callable[[], int]] = None,
    ) -> None:
        self._clock = clock or time.perf_counter_ns
        self._ring = _Ring(capacity)
        self._open: Optional[Tuple[str, int]] = None
        self._events = 0
        self._stalled = 0
        self._unsolicited = 0
        self._outputs: Dict[str, int] = {}
        self._started = self._clock()

    # ---------------------------------------------------------------- 采集侧
    def begin_event(self, input_id: str) -> None:
        """标记一个输入事件开始处理（由 Node 包装层在拿到事件后调用）。"""
        now = self._clock()
        open_window = self._open
        if open_window is not None:
            # 上一个事件还没发出任何输出就被下一个事件顶掉了：记为 stalled，
            # 但样本保留，否则"卡住的那个事件"在统计里会彻底消失。
            self._stalled += 1
            self._ring.append((open_window[0], now - open_window[1]))
        self._open = (input_id, now)
        self._events += 1

    def record_send(self, output_id: str) -> None:
        """标记一次输出发送；若有打开的事件窗口，则结算其处理耗时。"""
        count = self._outputs.get(output_id)
        self._outputs[output_id] = 1 if count is None else count + 1
        open_window = self._open
        if open_window is None:
            self._unsolicited += 1
            return
        self._ring.append((open_window[0], self._clock() - open_window[1]))
        self._open = None

    def reset(self) -> None:
        """清空全部统计，并把计时起点重置到现在。"""
        self._ring = _Ring(self._ring.capacity)
        self._open = None
        self._events = 0
        self._stalled = 0
        self._unsolicited = 0
        self._outputs.clear()
        self._started = self._clock()

    # ---------------------------------------------------------------- 报告侧
    def snapshot(self) -> Dict[str, Any]:
        """产出一份可序列化的统计快照（耗时统一换算成毫秒）。"""
        window_s = (self._clock() - self._started) / 1e9
        buckets: Dict[str, List[float]] = {}
        for input_id, elapsed_ns in self._ring.snapshot():
            buckets.setdefault(input_id, []).append(elapsed_ns / 1e6)

        inputs: Dict[str, Dict[str, float]] = {}
        for input_id, values in buckets.items():
            values.sort()
            inputs[input_id] = {
                "count": len(values),
                "mean_ms": sum(values) / len(values),
                "p50_ms": _percentile(values, 0.50),
                "p95_ms": _percentile(values, 0.95),
                "p99_ms": _percentile(values, 0.99),
                "max_ms": values[-1],
            }

        outputs = {
            output_id: {
                "count": count,
                # 速率按整个观测窗口算，避免短窗口抖动放大成几十万的虚高 Hz
                "hz": count / window_s if window_s > 0 else 0.0,
            }
            for output_id, count in self._outputs.items()
        }

        return {
            "events": self._events,
            "sampled": len(self._ring),
            "capacity": self._ring.capacity,
            "stalled": self._stalled,
            "unsolicited": self._unsolicited,
            "window_s": window_s,
            "inputs": inputs,
            "outputs": outputs,
        }
