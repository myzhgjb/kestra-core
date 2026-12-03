"""执行追踪器：记录每个任务的耗时、尝试次数与状态转换路径。"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

from .parser import ParsedFlow
from .state import StateMachine, TaskState


@dataclass
class TaskTiming:
    """单个任务的计时数据。"""

    task_id: str
    started: float = 0.0
    finished: float = 0.0
    attempts: int = 0
    note: str = ""

    @property
    def duration_ms(self) -> float:
        return (self.finished - self.started) * 1000 if self.finished else 0.0


class ExecutionTracker:
    """任务耗时与状态统计，供 CLI 输出状态流转表。"""

    def __init__(self) -> None:
        self.timings: dict[str, TaskTiming] = {}

    def start(self, task_id: str) -> None:
        self.timings[task_id] = TaskTiming(task_id=task_id, started=time.perf_counter())

    def finish(self, task_id: str, attempts: int, state: TaskState,
               machine: StateMachine) -> None:
        timing = self.timings.setdefault(task_id, TaskTiming(task_id))
        timing.finished = time.perf_counter()
        timing.attempts = attempts
        timing.note = machine.state(task_id).value if machine.state(task_id) != state else ""

    def skip(self, task_id: str, reason: str) -> None:
        """依赖失败导致未执行的任务也留痕。"""
        self.timings[task_id] = TaskTiming(task_id=task_id, note=reason)

    def stats(self) -> dict:
        durations = [t.duration_ms for t in self.timings.values() if t.finished]
        return {
            "total_tasks": len(self.timings),
            "executed": len(durations),
            "total_duration_ms": round(sum(durations), 3),
            "avg_duration_ms": round(sum(durations) / len(durations), 3) if durations else 0.0,
            "retried_tasks": sum(1 for t in self.timings.values() if t.attempts > 1),
        }

    def table(self, flow: ParsedFlow, machine: StateMachine) -> str:
        """打印状态流转表：类型、最终状态、尝试次数、流转路径、耗时。"""
        lines = [
            f"{'任务':<12} {'类型':<10} {'最终状态':<10} {'尝试':>4} {'耗时(ms)':>9}  状态流转",
            "-" * 96,
        ]
        for task_id in flow.tasks:
            task = flow.tasks[task_id]
            timing = self.timings.get(task_id, TaskTiming(task_id))
            state = machine.state(task_id).value
            if timing.note and not timing.finished:
                state = timing.note  # 未执行：显示阻塞原因
            lines.append(
                f"{task_id:<12} {task.type:<10} {state:<10} {timing.attempts:>4} "
                f"{timing.duration_ms:>9.3f}  {machine.path(task_id)}"
            )
        return "\n".join(lines)
