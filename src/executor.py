"""任务执行器：python / script / http / ai_agent 四种任务类型。

全部离线模拟：python 用受限表达式求值，script 打印命令清单，
http 返回模拟响应，ai_agent 按关键词生成摘要。不发起真实网络请求。
"""

from __future__ import annotations

import time

from .parser import TaskNode

# 受限内置函数：避免表达式访问文件、模块或执行任意代码
SAFE_BUILTINS = {
    "len": len,
    "sum": sum,
    "max": max,
    "min": min,
    "abs": abs,
    "round": round,
    "str": str,
    "int": int,
    "float": float,
}


class TaskExecutor:
    """按任务类型分派执行，并支持模拟前 N 次失败以验证重试。"""

    def __init__(self) -> None:
        self._attempts: dict[str, int] = {}
        self._executed: list[str] = []

    def reset(self) -> None:
        self._attempts.clear()
        self._executed.clear()

    def execute(self, task: TaskNode, context: dict) -> dict:
        attempt = self._attempts.get(task.id, 0) + 1
        self._attempts[task.id] = attempt
        if attempt <= task.fail_times:
            raise RuntimeError(f"模拟 {task.id} 第 {attempt} 次执行失败（网络抖动）")

        handler = {
            "python": self._python,
            "script": self._script,
            "http": self._http,
            "ai_agent": self._ai_agent,
        }[task.type]
        output = handler(task, context)
        output["_attempt"] = attempt
        self._executed.append(task.id)
        return output

    def attempts(self, task_id: str) -> int:
        return self._attempts.get(task_id, 0)

    def _python(self, task: TaskNode, context: dict) -> dict:
        expression = task.commands[0] if task.commands else "None"
        scope = dict(context)
        try:
            value = eval(expression, {"__builtins__": SAFE_BUILTINS}, scope)  # noqa: S307
        except Exception as exc:
            raise RuntimeError(f"python 任务表达式执行失败: {expression} -> {exc}") from exc
        return {"type": "python", "expression": expression, "result": value}

    def _script(self, task: TaskNode, context: dict) -> dict:
        time.sleep(0.01)  # 模拟命令执行耗时，让耗时统计有真实差异
        return {
            "type": "script",
            "exit_code": 0,
            "stdout": task.params.get("stdout", " | ".join(task.commands)),
        }

    def _http(self, task: TaskNode, context: dict) -> dict:
        url = str(task.params.get("url", "https://api.example.com/health"))
        if "fail" in url:
            raise RuntimeError(f"HTTP 请求失败: {url}")
        time.sleep(0.01)
        return {"type": "http", "url": url, "status_code": 200,
                "body": {"ok": True, "source": "mock"}}

    def _ai_agent(self, task: TaskNode, context: dict) -> dict:
        prompt = str(task.params.get("prompt", task.commands[0] if task.commands else ""))
        if "ETL" in prompt or "数据" in prompt:
            summary = "数据管道运行稳定，建议对高价值线索优先跟进"
        elif "异常" in prompt:
            summary = "检测到 1 次瞬时失败，重试后已恢复"
        else:
            summary = f"已处理请求：{prompt[:24]}"
        time.sleep(0.01)
        return {
            "type": "ai_agent",
            "model": "mock-agent",
            "prompt": prompt,
            "summary": summary,
            "tokens": max(8, len(prompt) // 2 + 24),
        }
