"""接真节点的参考写法（需要本机已装 dora 运行时，故不参与离线测试）。

和示例里的假节点相比，业务代码一行都没改，只有构造那行多了 ``MeteredNode``。
"""

from __future__ import annotations

from dora import Node

from flowmeter import MeteredNode


def main() -> None:
    # report_every=500：每 500 个事件往日志面板打一份 p50/p95/p99 快照
    node = MeteredNode(Node(), report_every=500)

    for event in node:
        if event["type"] == "INPUT":
            number = event["value"][0].as_py()
            node.send_output("doubled", number * 2)
        elif event["type"] == "STOP":
            break

    print(node.report())


if __name__ == "__main__":
    main()
