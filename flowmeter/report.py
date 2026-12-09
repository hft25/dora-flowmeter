"""把 :meth:`LatencyMeter.snapshot` 的结构化结果渲染成能直接看的两张表。

只做字符串排版，不做聚合——聚合留在 meter 里，避免"报告逻辑"和"统计口径"
两处各写一套。
"""

from __future__ import annotations

import unicodedata
from typing import Any, Dict

__all__ = ["format_snapshot"]


def _fmt_ms(value: float) -> str:
    """毫秒自适应精度：亚毫秒级保留 3 位，毫秒级保留 2 位。"""
    if value < 1.0:
        return f"{value:.3f}"
    return f"{value:.2f}"


def _width(text: str) -> int:
    """字符串的终端显示宽度：CJK 全角字符占 2 列。"""
    return sum(2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1 for ch in text)


def _pad(text: str, width: int) -> str:
    """按显示宽度左对齐补齐（中文表头与 ASCII 数据列才能对齐）。"""
    return text + " " * max(0, width - _width(text))


def format_snapshot(snapshot: Dict[str, Any]) -> str:
    """返回纯文本报告。

    入参必须是 :meth:`flowmeter.LatencyMeter.snapshot` 的返回值；函数不修改它。
    """
    lines = [
        "延迟快照 | 窗口 {window:.2f}s | 事件 {events} | 样本 {sampled}/{capacity}"
        " | 长尾未产出 {stalled} | 未配对发送 {unsolicited}".format(
            window=snapshot.get("window_s", 0.0),
            events=snapshot.get("events", 0),
            sampled=snapshot.get("sampled", 0),
            capacity=snapshot.get("capacity", 0),
            stalled=snapshot.get("stalled", 0),
            unsolicited=snapshot.get("unsolicited", 0),
        )
    ]

    header = _pad("输入", 18) + _pad("样本", 8) + _pad("p50(ms)", 10)
    header += _pad("p95(ms)", 10) + _pad("p99(ms)", 10) + _pad("max(ms)", 10) + "均值(ms)"
    lines.append(header)
    lines.append("-" * _width(header))

    inputs = snapshot.get("inputs") or {}
    if not inputs:
        lines.append(_pad("（无样本）", 18))
    for input_id in sorted(inputs):
        stats = inputs[input_id]
        rows = [
            _pad(input_id, 18),
            _pad(str(stats["count"]), 8),
            _pad(_fmt_ms(stats["p50_ms"]), 10),
            _pad(_fmt_ms(stats["p95_ms"]), 10),
            _pad(_fmt_ms(stats["p99_ms"]), 10),
            _pad(_fmt_ms(stats["max_ms"]), 10),
            _fmt_ms(stats["mean_ms"]),
        ]
        lines.append("".join(rows))

    outputs = snapshot.get("outputs") or {}
    if outputs:
        lines.append("")
        out_header = _pad("输出", 18) + _pad("次数", 10) + "速率(Hz)"
        lines.append(out_header)
        lines.append("-" * _width(out_header))
        for output_id in sorted(outputs):
            stats = outputs[output_id]
            lines.append(
                _pad(output_id, 18)
                + _pad(str(stats["count"]), 10)
                + f"{stats['hz']:.1f}"
            )

    return "\n".join(lines)
