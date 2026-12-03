"""流程定义解析层：用 dict 模拟 YAML 文件，解析成任务图。

真实 Kestra 用 YAML 描述流程，例如：

    id: etl_ai
    namespace: demo
    tasks:
      - id: extract
        type: python
        commands: ["100 + 23"]
      - id: transform
        type: script
        dependsOn: [extract]

这里用等价的 Python dict 表达同样的结构，避免引入 PyYAML 依赖；
解析结果供 DAGScheduler 做拓扑调度，供 FlowRunner 执行。
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class TaskNode:
    """单个任务节点。"""

    id: str
    type: str
    commands: list[str] = field(default_factory=list)
    depends_on: list[str] = field(default_factory=list)
    group: str = "default"
    retry: int = 0
    fail_times: int = 0
    params: dict = field(default_factory=dict)


@dataclass
class ParsedFlow:
    """解析后的流程：id、命名空间与任务表。"""

    id: str
    namespace: str
    tasks: dict[str, TaskNode] = field(default_factory=dict)
    description: str = ""

    def __len__(self) -> int:
        return len(self.tasks)


class FlowParser:
    """把 dict（模拟 YAML）解析成 ParsedFlow，并做静态校验。"""

    SUPPORTED_TYPES = {"python", "script", "http", "ai_agent"}

    def parse(self, definition: dict) -> ParsedFlow:
        if not isinstance(definition, dict):
            raise TypeError("流程定义必须是 dict")
        flow_id = definition.get("id")
        if not flow_id:
            raise ValueError("流程定义缺少 id")
        flow = ParsedFlow(
            id=str(flow_id),
            namespace=str(definition.get("namespace", "default")),
            description=str(definition.get("description", "")),
        )
        raw_tasks = definition.get("tasks")
        if not isinstance(raw_tasks, list) or not raw_tasks:
            raise ValueError("流程定义必须包含非空 tasks 列表")

        for raw in raw_tasks:
            task = self._parse_task(raw)
            if task.id in flow.tasks:
                raise ValueError(f"任务 id 重复: {task.id}")
            flow.tasks[task.id] = task

        for task in flow.tasks.values():
            for dep in task.depends_on:
                if dep not in flow.tasks:
                    raise ValueError(f"任务 {task.id} 依赖了不存在的任务: {dep}")
            if task.retry < 0:
                raise ValueError(f"任务 {task.id} 的 retry 不能为负数")
        return flow

    def _parse_task(self, raw: dict) -> TaskNode:
        if not isinstance(raw, dict) or not raw.get("id"):
            raise ValueError(f"任务定义缺少 id: {raw!r}")
        task_type = str(raw.get("type", "script"))
        if task_type not in self.SUPPORTED_TYPES:
            raise ValueError(f"不支持的任务类型: {task_type}")
        commands = raw.get("commands", [])
        if isinstance(commands, str):
            commands = [commands]
        return TaskNode(
            id=str(raw["id"]),
            type=task_type,
            commands=[str(c) for c in commands],
            depends_on=[str(d) for d in raw.get("dependsOn", [])],
            group=str(raw.get("group", "default")),
            retry=int(raw.get("retry", 0)),
            fail_times=int(raw.get("failTimes", 0)),
            params=dict(raw.get("params", {})),
        )
