"""Kestra mini 单元测试：解析、调度、状态机、重试、执行器、追踪。

运行：python -m unittest discover -s tests -v
"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.cli import FLOW_DEFINITION  # noqa: E402
from src.executor import TaskExecutor  # noqa: E402
from src.parser import FlowParser, TaskNode  # noqa: E402
from src.runner import FlowRunner  # noqa: E402
from src.scheduler import DAGScheduler  # noqa: E402
from src.state import StateMachine, TaskState  # noqa: E402
from src.tracker import ExecutionTracker  # noqa: E402


class TestParser(unittest.TestCase):
    def test_parse_flow(self):
        flow = FlowParser().parse(FLOW_DEFINITION)
        self.assertEqual(flow.id, "etl_ai_pipeline")
        self.assertEqual(flow.namespace, "demo")
        self.assertEqual(len(flow), 6)
        self.assertEqual(flow.tasks["extract"].type, "python")
        self.assertEqual(flow.tasks["load"].depends_on, ["transform", "validate"])
        self.assertEqual(flow.tasks["extract"].fail_times, 1)

    def test_missing_id(self):
        with self.assertRaises(ValueError):
            FlowParser().parse({"tasks": [{"id": "a", "type": "script"}]})

    def test_duplicate_task_id(self):
        definition = {"id": "x", "tasks": [
            {"id": "a", "type": "script"}, {"id": "a", "type": "python"}]}
        with self.assertRaisesRegex(ValueError, "重复"):
            FlowParser().parse(definition)

    def test_unknown_dependency(self):
        definition = {"id": "x", "tasks": [
            {"id": "a", "type": "script", "dependsOn": ["ghost"]}]}
        with self.assertRaisesRegex(ValueError, "不存在"):
            FlowParser().parse(definition)

    def test_unsupported_type(self):
        definition = {"id": "x", "tasks": [{"id": "a", "type": "docker"}]}
        with self.assertRaisesRegex(ValueError, "不支持"):
            FlowParser().parse(definition)


class TestScheduler(unittest.TestCase):
    def test_cycle_detection(self):
        definition = {"id": "cycle", "tasks": [
            {"id": "a", "type": "script", "dependsOn": ["b"]},
            {"id": "b", "type": "script", "dependsOn": ["a"]},
        ]}
        flow = FlowParser().parse(definition)
        self.assertTrue(DAGScheduler(flow).detect_cycle())
        with self.assertRaisesRegex(ValueError, "循环依赖"):
            DAGScheduler(flow).schedule()

    def test_parallel_batches(self):
        flow = FlowParser().parse(FLOW_DEFINITION)
        batches = DAGScheduler(flow).schedule()
        self.assertEqual(batches[0], ["extract"])
        self.assertEqual(batches[1], ["transform", "validate"])
        self.assertEqual(batches[2], ["load"])
        self.assertEqual(batches[3], ["summarize"])
        self.assertEqual(batches[4], ["notify"])
        self.assertEqual(len(DAGScheduler(flow).flat_order()), 6)


class TestStateMachine(unittest.TestCase):
    def test_transition_path(self):
        machine = StateMachine()
        machine.transition("t", TaskState.RUNNING)
        machine.transition("t", TaskState.SUCCESS)
        self.assertEqual(machine.state("t"), TaskState.SUCCESS)
        self.assertEqual(machine.path("t"),
                         "CREATED -> RUNNING -> SUCCESS")

    def test_invalid_transition(self):
        machine = StateMachine()
        with self.assertRaisesRegex(ValueError, "非法状态转换"):
            machine.transition("t", TaskState.SUCCESS)

    def test_retry_limit(self):
        machine = StateMachine(retry_limit=1)
        self.assertTrue(machine.should_retry("t", 1))
        for state in (TaskState.RUNNING, TaskState.FAILED, TaskState.RETRYING,
                      TaskState.RUNNING, TaskState.FAILED):
            machine.transition("t", state)
        self.assertEqual(machine.failures["t"], 2)
        self.assertFalse(machine.should_retry("t", 1))
        self.assertIn("RETRYING", machine.path("t"))


class TestExecutor(unittest.TestCase):
    def test_python_task(self):
        task = TaskNode("calc", "python", commands=["100 + 23"])
        out = TaskExecutor().execute(task, {})
        self.assertEqual(out["result"], 123)
        self.assertEqual(out["_attempt"], 1)

    def test_script_and_http_tasks(self):
        executor = TaskExecutor()
        script = TaskNode("s", "script", commands=["echo hi"],
                          params={"stdout": "done"})
        self.assertEqual(executor.execute(script, {})["stdout"], "done")
        http = TaskNode("h", "http", params={"url": "https://api.example.com/x"})
        self.assertEqual(executor.execute(http, {})["status_code"], 200)
        bad = TaskNode("bad", "http", params={"url": "https://fail.example.com"})
        with self.assertRaises(RuntimeError):
            executor.execute(bad, {})

    def test_ai_agent_task(self):
        task = TaskNode("ai", "ai_agent", params={"prompt": "请分析 ETL 数据"})
        out = TaskExecutor().execute(task, {})
        self.assertIn("数据管道", out["summary"])
        self.assertGreater(out["tokens"], 0)

    def test_flaky_task_succeeds_on_second_attempt(self):
        executor = TaskExecutor()
        task = TaskNode("flaky", "python", commands=["1 + 1"], fail_times=1)
        with self.assertRaises(RuntimeError):
            executor.execute(task, {})
        self.assertEqual(executor.execute(task, {})["result"], 2)
        self.assertEqual(executor.attempts("flaky"), 2)


class TestRunnerAndTracker(unittest.TestCase):
    def test_run_success_with_retry(self):
        result = FlowRunner().run(FLOW_DEFINITION)
        self.assertEqual(result["status"], "success")
        machine = result["states"]
        self.assertEqual(machine.state("extract"), TaskState.SUCCESS)
        self.assertIn("FAILED -> RETRYING -> RUNNING -> SUCCESS", machine.path("extract"))
        self.assertEqual(result["tracker"].timings["extract"].attempts, 2)
        self.assertEqual(result["outputs"]["load"]["result"], 123)

    def test_tracker_stats_and_table(self):
        result = FlowRunner().run(FLOW_DEFINITION)
        stats = result["tracker"].stats()
        self.assertEqual(stats["total_tasks"], 6)
        self.assertEqual(stats["executed"], 6)
        self.assertEqual(stats["retried_tasks"], 1)
        self.assertGreater(stats["total_duration_ms"], 0)
        table = result["tracker"].table(result["flow"], result["states"])
        self.assertIn("extract", table)
        self.assertIn("RETRYING", table)

    def test_permanent_failure_blocks_downstream(self):
        definition = {
            "id": "broken",
            "tasks": [
                {"id": "a", "type": "python", "commands": ["1"], "retry": 0, "failTimes": 9},
                {"id": "b", "type": "script", "dependsOn": ["a"]},
            ],
        }
        result = FlowRunner().run(definition)
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["states"].state("a"), TaskState.FAILED)
        self.assertEqual(result["states"].state("b"), TaskState.CREATED)
        self.assertEqual(result["tracker"].timings["b"].note, "BLOCKED")
        self.assertIn("BLOCKED", result["tracker"].table(result["flow"], result["states"]))

    def test_tracker_standalone(self):
        tracker = ExecutionTracker()
        machine = StateMachine()
        tracker.start("t")
        machine.transition("t", TaskState.RUNNING)
        machine.transition("t", TaskState.SUCCESS)
        tracker.finish("t", 1, TaskState.SUCCESS, machine)
        self.assertEqual(tracker.stats()["executed"], 1)
        self.assertGreaterEqual(tracker.timings["t"].duration_ms, 0)


if __name__ == "__main__":
    unittest.main()
