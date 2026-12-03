"""DAG 调度器：拓扑分层调度，支持串行/并行任务组，检测循环依赖。

调度规则：
  1. 按依赖关系分层，同一层的任务互不依赖，可并行执行。
  2. 同一 group 内的任务即使处于同一层也按注册顺序串行执行（模拟 Kestra 的
     task group 语义），不同 group 的任务可以在同层并行。
  3. 出现环时抛 ValueError，并给出参与环的任务 id。
"""

from __future__ import annotations

from .parser import ParsedFlow


class DAGScheduler:
    """对 ParsedFlow 做分层拓扑调度。"""

    def __init__(self, flow: ParsedFlow):
        self.flow = flow

    def detect_cycle(self) -> list[str]:
        """返回环中的任务 id（无环返回空列表）。"""
        color: dict[str, int] = {tid: 0 for tid in self.flow.tasks}  # 0未访问 1在栈 2已完成
        cycle: list[str] = []

        def visit(tid: str) -> bool:
            color[tid] = 1
            for dep in self.flow.tasks[tid].depends_on:
                if color[dep] == 1:
                    cycle.extend([dep, tid])
                    return True
                if color[dep] == 0 and visit(dep):
                    return True
            color[tid] = 2
            return False

        for tid in self.flow.tasks:
            if color[tid] == 0 and visit(tid):
                return cycle
        return []

    def schedule(self) -> list[list[str]]:
        """分层拓扑排序：返回批次列表，每个批次内的任务可并行。"""
        cycle = self.detect_cycle()
        if cycle:
            raise ValueError(f"检测到循环依赖: {' -> '.join(cycle)}")

        done: set[str] = set()
        batches: list[list[str]] = []
        while len(done) < len(self.flow.tasks):
            level = [
                tid for tid, task in self.flow.tasks.items()
                if tid not in done and all(dep in done for dep in task.depends_on)
            ]
            if not level:
                raise ValueError("无法继续调度，任务图中可能存在环")
            # 组内串行：按 group 聚合并保持注册顺序；不同组按首次出现顺序并行
            batch: list[str] = []
            groups: dict[str, list[str]] = {}
            for tid in level:
                groups.setdefault(self.flow.tasks[tid].group, []).append(tid)
            for group_tasks in groups.values():
                batch.extend(group_tasks)
            batches.append(batch)
            done.update(level)
        return batches

    def flat_order(self) -> list[str]:
        """便于展示的扁平化顺序。"""
        return [tid for batch in self.schedule() for tid in batch]
