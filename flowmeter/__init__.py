"""FlowMeter：给机器人数据流节点加一层零依赖的实时延迟观测。

对外只暴露三个名字：计量核心 :class:`LatencyMeter`、节点代理
:class:`MeteredNode`、报告渲染 :func:`format_snapshot`。
"""

from .meter import LatencyMeter
from .node import MeteredNode
from .report import format_snapshot

__all__ = ["LatencyMeter", "MeteredNode", "format_snapshot"]
__version__ = "0.1.0"
