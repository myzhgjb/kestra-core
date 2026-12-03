"""CLI 演示入口：定义一个 ETL + AI 流程，调度执行并展示状态流转。

用法：
  python -m src.cli demo    # 完整演示（失败重试 + 状态表）
  python -m src.cli graph   # 只打印调度批次
  python -m src.cli cycle   # 演示循环依赖检测
"""

from __future__ import annotations

import sys

from .parser import FlowParser
from .runner import FlowRunner
from .scheduler import DAGScheduler

# 用 dict 模拟 Kestra 的 YAML 流程定义
FLOW_DEFINITION: dict = {
    "id": "etl_ai_pipeline",
    "namespace": "demo",
    "description": "抽取数据 → 清洗/校验 → 装载 → AI 摘要 → 通知",
    "tasks": [
        {
            "id": "extract", "type": "python", "group": "etl",
            "commands": ["100 + 23"], "retry": 1, "failTimes": 1,
        },
        {
            "id": "transform", "type": "script", "group": "etl",
            "commands": ["python transform.py --input raw.csv"],
            "dependsOn": ["extract"], "params": {"stdout": "cleaned 123 rows"},
        },
        {
            "id": "validate", "type": "script", "group": "quality",
            "commands": ["check schema --strict"],
            "dependsOn": ["extract"], "params": {"stdout": "schema ok"},
        },
        {
            "id": "load", "type": "python", "group": "etl",
            "commands": ["len('loaded') + 117"],
            "dependsOn": ["transform", "validate"],
        },
        {
            "id": "summarize", "type": "ai_agent", "group": "ai",
            "commands": ["分析 ETL 数据"], "dependsOn": ["load"],
            "params": {"prompt": "请分析 ETL 数据并给出线索跟进建议"},
        },
        {
            "id": "notify", "type": "http", "group": "ai",
            "dependsOn": ["summarize"],
            "params": {"url": "https://api.example.com/notify"},
        },
    ],
}


def demo() -> None:
    print("=" * 88)
    print("Kestra mini - YAML 流程编排 / 拓扑调度 / 状态追踪演示")
    print("=" * 88)

    print("\n[1] 解析流程定义（dict 模拟 YAML）")
    flow = FlowParser().parse(FLOW_DEFINITION)
    print(f"  流程: {flow.namespace}.{flow.id} — {flow.description}")
    print(f"  任务数: {len(flow)}  类型分布: {_type_counts(flow)}")

    print("\n[2] DAG 分层调度（同组串行，不同组并行）")
    batches = DAGScheduler(flow).schedule()
    for i, batch in enumerate(batches, 1):
        print(f"  第 {i} 批: {', '.join(batch)}")

    print("\n[3] 执行流程（extract 第 1 次失败，自动重试后成功）")
    result = FlowRunner(retry_limit=1).run(FLOW_DEFINITION)
    machine = result["states"]
    extract_path = machine.path("extract")
    print(f"  extract 状态流转: {extract_path}")
    print(f"  extract 尝试次数: {result['tracker'].timings['extract'].attempts}")
    print(f"  流程最终状态: {result['status']}")

    print("\n[4] 任务状态流转表")
    print(result["tracker"].table(flow, machine))

    print("\n[5] 追踪统计与 AI 摘要")
    print(f"  统计: {result['tracker'].stats()}")
    print(f"  AI 摘要: {result['outputs']['summarize']['summary']}")
    print(f"  通知结果: HTTP {result['outputs']['notify']['status_code']}")


def graph() -> None:
    flow = FlowParser().parse(FLOW_DEFINITION)
    print("流程:", f"{flow.namespace}.{flow.id}")
    for i, batch in enumerate(DAGScheduler(flow).schedule(), 1):
        print(f"批次 {i}: {batch}")
    for task in flow.tasks.values():
        print(f"  {task.id:<10} type={task.type:<9} group={task.group:<8} "
              f"dependsOn={task.depends_on}")


def cycle() -> None:
    bad = {
        "id": "bad_flow",
        "tasks": [
            {"id": "a", "type": "script", "dependsOn": ["b"]},
            {"id": "b", "type": "script", "dependsOn": ["a"]},
        ],
    }
    flow = FlowParser().parse(bad)
    try:
        DAGScheduler(flow).schedule()
    except ValueError as exc:
        print("循环依赖已拦截:", exc)


def _type_counts(flow) -> str:
    counts: dict[str, int] = {}
    for task in flow.tasks.values():
        counts[task.type] = counts.get(task.type, 0) + 1
    return ", ".join(f"{k}={v}" for k, v in sorted(counts.items()))


def main() -> None:
    cmd = sys.argv[1] if len(sys.argv) > 1 else "demo"
    if cmd == "demo":
        demo()
    elif cmd == "graph":
        graph()
    elif cmd == "cycle":
        cycle()
    else:
        print(__doc__)


if __name__ == "__main__":
    main()
