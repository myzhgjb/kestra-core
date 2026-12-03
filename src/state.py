"""任务状态机：CREATED → RUNNING → SUCCESS / FAILED → RETRYING → RUNNING。

失败自动重试由状态机决定：StateMachine.should_retry() 查询任务是否已用尽重试次数；
状态转换本身经过白名单校验，非法跳转直接抛错，避免状态被意外改写。
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from enum import Enum


class TaskState(str, Enum):
    CREATED = "CREATED"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    RETRYING = "RETRYING"


ALLOWED: dict[TaskState, set[TaskState]] = {
    TaskState.CREATED: {TaskState.RUNNING},
    TaskState.RUNNING: {TaskState.SUCCESS, TaskState.FAILED},
    TaskState.FAILED: {TaskState.RETRYING},
    TaskState.RETRYING: {TaskState.RUNNING},
    TaskState.SUCCESS: set(),
}


@dataclass
class Transition:
    """一次状态转换记录。"""

    task_id: str
    from_state: TaskState
    to_state: TaskState
    ts: float


class StateMachine:
    """维护每个任务的状态、转换历史与失败次数。"""

    def __init__(self, retry_limit: int = 1) -> None:
        if retry_limit < 0:
            raise ValueError("retry_limit 不能为负数")
        self.retry_limit = retry_limit
        self.states: dict[str, TaskState] = {}
        self.history: dict[str, list[Transition]] = {}
        self.failures: dict[str, int] = {}

    def state(self, task_id: str) -> TaskState:
        return self.states.get(task_id, TaskState.CREATED)

    def transition(self, task_id: str, to: TaskState) -> Transition:
        current = self.state(task_id)
        if to not in ALLOWED[current]:
            raise ValueError(f"非法状态转换: {current.value} -> {to.value} ({task_id})")
        if to == TaskState.FAILED:
            self.failures[task_id] = self.failures.get(task_id, 0) + 1
        record = Transition(task_id, current, to, time.time())
        self.states[task_id] = to
        self.history.setdefault(task_id, []).append(record)
        return record

    def should_retry(self, task_id: str, task_retry: int = 0) -> bool:
        """任务级 retry 与全局 retry_limit 取较小值。"""
        limit = min(self.retry_limit, task_retry)
        return self.failures.get(task_id, 0) <= limit

    def path(self, task_id: str) -> str:
        """状态流转路径，例如 CREATED -> RUNNING -> FAILED -> RETRYING。"""
        states = [TaskState.CREATED.value]
        states.extend(t.to_state.value for t in self.history.get(task_id, []))
        return " -> ".join(states)
