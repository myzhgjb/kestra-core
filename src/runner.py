"""流程运行器：把解析、调度、状态机、执行器、追踪器串成完整闭环。"""

from __future__ import annotations

from .executor import TaskExecutor
from .parser import FlowParser, ParsedFlow
from .scheduler import DAGScheduler
from .state import StateMachine, TaskState
from .tracker import ExecutionTracker


class FlowRunner:
    """Kestra mini 的门面类：run(definition) 即可执行整个 YAML-like 流程。"""

    def __init__(self, retry_limit: int = 1) -> None:
        self.parser = FlowParser()
        self.executor = TaskExecutor()
        self.retry_limit = retry_limit

    def run(self, definition: dict) -> dict:
        flow: ParsedFlow = self.parser.parse(definition)
        batches = DAGScheduler(flow).schedule()
        machine = StateMachine(self.retry_limit)
        tracker = ExecutionTracker()
        self.executor.reset()
        context: dict[str, dict] = {}
        blocked: set[str] = set()
        failed = False

        for batch in batches:
            for task_id in batch:
                task = flow.tasks[task_id]
                if any(dep in blocked for dep in task.depends_on):
                    tracker.skip(task_id, "BLOCKED")
                    blocked.add(task_id)
                    failed = True
                    continue

                machine.transition(task_id, TaskState.RUNNING)
                tracker.start(task_id)
                while True:
                    try:
                        output = self.executor.execute(task, context)
                        machine.transition(task_id, TaskState.SUCCESS)
                        context[task_id] = output
                        context.update(output)
                        break
                    except Exception as exc:
                        machine.transition(task_id, TaskState.FAILED)
                        if not machine.should_retry(task_id, task.retry):
                            blocked.add(task_id)
                            failed = True
                            break
                        machine.transition(task_id, TaskState.RETRYING)
                        machine.transition(task_id, TaskState.RUNNING)

                tracker.finish(
                    task_id,
                    self.executor.attempts(task_id),
                    machine.state(task_id),
                    machine,
                )

        return {
            "status": "failed" if failed else "success",
            "flow": flow,
            "batches": batches,
            "states": machine,
            "tracker": tracker,
            "outputs": context,
        }
