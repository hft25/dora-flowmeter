# FlowMeter

**给机器人数据流节点加一层零依赖的实时延迟观测层** —— 三行接入，拿到每个输入端口的 p50/p95/p99。

> 面向 DORA（Dataflow-Oriented Robotic Architecture）风格的 Python 节点：`Node()` → `MeteredNode(Node())`，
> 业务代码一行不动，就能回答"这一帧在我这个节点里待了多久、慢在哪个端口"。

---

## 为什么需要它

机器人数据流框架把**传输面**做得很薄：小消息走 express、大消息走共享内存、跨机自动降级网络，
端到端链路延迟可以压到毫秒级。但当链路真的变慢时，现场最常见的问题是：

- 传输没事、总耗时也没事，**到底哪一段节点在拖后腿**？
- 一个节点有 5 个输入端口，**是相机帧慢，还是里程计慢**？
- 偶发的 200ms 卡顿，**是长尾还是平均值被拖平了**？

框架本身通常只回答"消息有没有送到"，不回答"消息在节点内部被处理了多久"。要回答就得手写埋点，
而手写埋点在真机上很快会退化成三种事故：统计口径每人一套、缓冲列表无界增长吃光内存、
埋点代码散落在业务分支里没法移除。

FlowMeter 把这件事收敛成一个模块：**代理节点、按端口聚合、样本有界、零依赖**。

## 快速开始

```bash
git clone https://github.com/hft25/dora-flowmeter.git
cd dora-flowmeter

python examples/pipeline_demo.py      # 离线回放三段流水线，定位瓶颈段
python bench/overhead.py              # 量化每事件计量开销
python -m unittest discover -s tests  # 14 项单元测试，纯标准库
```

在真实节点里只需要改构造这一行：

```python
from dora import Node
from flowmeter import MeteredNode

node = MeteredNode(Node(), report_every=500)   # 每 500 个事件自动打一份快照

for event in node:
    if event["type"] == "INPUT":
        process(event)
        node.send_output("result", arr)        # 透传，内部自动结算耗时
```

随时手动取报告：

```python
print(node.report())
```

```
延迟快照 | 窗口 0.96s | 事件 800 | 样本 800/8192 | 长尾未产出 0 | 未配对发送 0
输入              样本    p50(ms)   p95(ms)   p99(ms)   max(ms)   均值(ms)
--------------------------------------------------------------------------
tick              800     1.08      1.67      1.89      2.74      1.19

输出              次数      速率(Hz)
------------------------------------
out               800       837.1
```

`report_every` 打的日志走标准库 `logging`，而 DORA 的 Python 节点会把 `logging` 转发进 tracing，
所以这行报告会**直接出现在数据流日志面板里**，不需要另接 Prometheus / OTel 采集器。

## ✨ 改进点 (My Contributions)

- **把"节点内处理延迟"变成一等公民指标**：原框架只有传输面的链路视图，没有"事件在节点内部待了多久"的出口。
  本层在取事件与发输出两个热路径点上自动配对，产出**按输入端口聚合**的 p50/p95/p99/max/均值，
  长尾问题不再被平均值抹平。
- **归属规则写死在一个地方**：一个事件发多个输出只认第一次发送的耗时（代表"处理完的时刻"），
  后续发送只计频次；没有事件窗口时的发送记为 `unsolicited`，不污染延迟样本。
  口径唯一，避免"每人一套埋点"。
- **固定容量环形缓冲（默认 8192 槽）**：真机节点动辄连跑数小时，样本缓冲不能随事件数线性增长；
  分位数只在 `snapshot()` 时计算，热路径上只写一个 `(端口, 纳秒)` 元组。
- **`stalled` 信号**：下一个事件到来时上一个事件还没产出任何输出，说明"输入没被消费完"。
  该窗口被计数并**保留样本**（而不是丢弃），这类隐性丢帧才会出现在 p99 上。
- **零依赖 + 零侵入**：只用标准库；包装层只拦 `__next__` / `next` / `send_output` 三个入口，
  其余属性（`log_info`、`dataflow_id`、MockNode 的 `outputs` 等）一律透传，
  因此既能在真节点上用，也能在纯 Python 的 MockNode 单测里用。
- **可测的时钟注入**：`LatencyMeter(clock=...)` 支持替换时钟，延迟断言是确定性数值而不是 `sleep` 出来的一团噪声。
- **配套基准与演示**：`bench/overhead.py` 给出每事件净成本；`examples/pipeline_demo.py` 演示"三段都毫秒级、
  总耗时看不出差异"的情况下如何靠 p95 一眼定位瓶颈段。

## 设计取舍

| 决策 | 选择 | 理由 |
|---|---|---|
| 依赖 | 只用标准库 | 机器人运行时环境受控，多一个三方包就多一份版本冲突与供应链风险 |
| 样本存储 | 固定容量环形缓冲 | 长跑节点不能无界增长；观测数据"最近的一段"比"全部历史"更有用 |
| 分位数 | 最近秩法（nearest-rank） | 运维对账要的是"真实的第 95 个样本有多慢"，插值数字不好对账 |
| 结算时机 | 先结算耗时，再真正 `send_output` | 否则会把序列化/传输开销算进"节点处理延迟"，等于把别人的锅记在自己头上 |
| 采样开销 | 热路径只写元组，分位数延后 | 计量代码在每个事件上都跑，任何多余分配都会被放大成端到端抖动 |
| 代理粒度 | 只拦三个入口，其余透传 | 侵入面越小越好，业务代码与既有测试不用改 |

## 开销与验证

本机（Windows / Python 3.13.14）`python bench/overhead.py` 实测，20 万事件 × 5 轮取最优：

| 方案 | 每事件 (µs) | 相对手工埋点 |
|---|---|---|
| 空转（地板） | 0.022 | — |
| 手工埋点（两次取时钟 + append） | 0.112 | 1.00x |
| FlowMeter（`begin_event` + `record_send`） | 0.358 | 3.21x |

- 相对手工埋点，FlowMeter 的**额外**成本约 **+0.25 µs/事件**；
- 纯计量路径吞吐上限约 **279 万事件/秒**；
- 换算到 1 kHz 的感知流：每帧预算 1000 µs，计量占用约 **0.04%**。

正确性由 14 项单元测试覆盖（分位数秩、环形覆盖、配对/未配对/长尾未产出、多输出只结算一次、
属性透传、周期报告节拍、空快照渲染等）：

```bash
python -m unittest discover -s tests -v     # Ran 14 tests ... OK
```

## 目录结构

```
dora-flowmeter/
├── flowmeter/
│   ├── meter.py      # LatencyMeter：环形缓冲 + 事件/输出配对 + 分位数
│   ├── node.py       # MeteredNode：透明代理，三入口拦截、其余透传
│   └── report.py     # 快照渲染成对齐表格（CJK 宽度处理）
├── examples/
│   ├── pipeline_demo.py     # 离线回放三段流水线，定位瓶颈段（纯标准库）
│   └── dora_integration.py  # 接真节点的参考写法（需 dora 运行时）
├── bench/overhead.py        # 每事件开销基准
└── tests/test_meter.py      # unittest，零三方依赖
```

## 已知限制

- 只覆盖 `send_output` 路径；`send_output_raw` / `send_service_request` 走 `__getattr__` 透传，
  当前不计入延迟统计（零拷贝路径的耗时应由采样侧单独度量，混在一起会让口径失真）。
- 统计是**单进程内**的：跨节点端到端延迟需要各节点打时间戳并做时钟对齐，属于另一个问题。
- 分位数基于最近 8192 条样本（可调），不是全历史分位数；这是有界内存换来的代价。
- 演示脚本用 `time.sleep` 模拟耗时，跑在 Windows 上会有 ~1ms 的定时器粒度，因此
  `sender` 段 p50 比其设定的 0.0002 ms 高出不少 —— 这是回放环境的噪声，不是计量误差。

## 兼容性

接口对齐 DORA 1.x 的 Python `Node`（`__next__` / `next(timeout)` / `send_output(id, data, metadata)`），
可直接包裹；任何实现了这三个入口的对象（包括纯 Python 的 MockNode）同样适用。

## License

Apache-2.0，见 [LICENSE](LICENSE)。
