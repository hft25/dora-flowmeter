"""把一个 dora 风格的 ``Node`` 包成"可计量"的节点。

用法（三行接入，业务代码一行都不用改）::

    from flowmeter import MeteredNode

    node = MeteredNode(Node())          # 原来写 node = Node()
    for event in node:                  # 迭代语义保持不变
        ...
        node.send_output("result", arr) # send_output 透传，内部自动结算耗时
    print(node.report())                # 随时取 p50/p95/p99

设计要点：**代理而非侵入**。包装层只拦两个真正在热路径上的方法
（取事件 / 发输出），其余属性一律透传给被包的节点，因此
``node.log_info()``、``node.dataflow_id()``、``node.outputs``（MockNode 的
断言用属性）都照常可用。
"""

from __future__ import annotations

import logging
from typing import Any, Dict, Optional

from .meter import LatencyMeter
from .report import format_snapshot

__all__ = ["MeteredNode"]

_DEFAULT_LOGGER = "flowmeter"


class MeteredNode:
    """透明代理：对外暴露与原节点一致的取事件 / 发输出接口。

    Args:
        node: 任何实现了 ``__next__``（或 ``next``）与 ``send_output`` 的对象，
            例如 ``dora.Node``、``dora.testing.MockNode``，或自建的假节点。
        capacity: 样本缓冲容量，见 :class:`flowmeter.LatencyMeter`。
        report_every: 每处理 N 个事件自动打一次报告；0 表示不自动打。
            报告走标准库 ``logging``——dora 的 Python 节点会把 logging 转发进
            tracing，所以这行日志会直接出现在数据流日志面板里，不用另接采集器。
        logger: 自定义 logger 名称，默认 ``"flowmeter"``。
    """

    def __init__(
        self,
        node: Any,
        *,
        capacity: int = 8192,
        report_every: int = 0,
        logger: Optional[str] = None,
    ) -> None:
        self._node = node
        self.meter = LatencyMeter(capacity=capacity)
        self._report_every = max(0, int(report_every))
        self._logger = logging.getLogger(logger or _DEFAULT_LOGGER)
        self._seen = 0

    # ------------------------------------------------------------ 取事件
    def __iter__(self) -> "MeteredNode":
        return self

    def __next__(self) -> Any:
        event = next(self._node)
        self._observe(event)
        return event

    def next(self, timeout: Optional[float] = None) -> Any:
        """与 ``Node.next(timeout)`` 对齐；返回 None 时不计入事件数。"""
        getter = getattr(self._node, "next", None)
        if getter is None:
            raise AttributeError(f"{type(self._node).__name__} 未实现 next()")
        event = getter(timeout)
        if event is not None:
            self._observe(event)
        return event

    def _observe(self, event: Any) -> None:
        # 只有 INPUT 才参与延迟计量：STOP 是终止信号，没有"处理耗时"可言，
        # 把它算进来只会污染 p50。
        kind = event.get("type") if hasattr(event, "get") else None
        if kind == "STOP":
            return  # 终止信号不参与计数，否则周期报告的节拍会被收尾事件打乱
        if kind == "INPUT":
            input_id = event.get("id", "")
            self.meter.begin_event(str(input_id))
        self._seen += 1
        if self._report_every and self._seen % self._report_every == 0:
            self._logger.info("flowmeter report\n%s", self.report())

    # ------------------------------------------------------------ 发输出
    def send_output(self, output_id: str, data: Any, metadata: Any = None) -> Any:
        # 顺序很关键：先结算耗时再真正发送。若先发后算，计量就把
        # 传输/序列化开销算进了"节点处理延迟"，等于把别人的锅记在自己头上。
        self.meter.record_send(output_id)
        return self._node.send_output(output_id, data, metadata)

    # ------------------------------------------------------------ 报告
    def snapshot(self) -> Dict[str, Any]:
        return self.meter.snapshot()

    def report(self) -> str:
        return format_snapshot(self.meter.snapshot())

    def reset(self) -> None:
        self.meter.reset()
        self._seen = 0

    # ------------------------------------------------------------ 透传
    def __getattr__(self, name: str) -> Any:
        """未显式定义的属性/方法一律转给被包节点（如 log_info、outputs）。"""
        return getattr(self._node, name)
