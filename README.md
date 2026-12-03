# Kestra mini — 工作流编排平台（核心功能精简实现）

> 用 Python 标准库复刻 Kestra 的核心能力：**YAML 流程解析 / DAG 拓扑调度 / 任务状态机 / 失败自动重试 / 执行追踪**。零第三方依赖，开箱即跑。

本项目是「AI 企业提效开源项目拆解」系列作品之一。原版是基于 Java 的编排平台，这里把最值得学习的调度内核抽出来，做成一个能读懂、能运行、能改的完整实现。

## 一、它解决什么问题

数据团队经常要把「抽数 → 清洗/校验 → 入库 → AI 摘要 → 通知」写成可复用的流程。手工维护会遇到：

| 痛点 | 本项目的解法 |
| --- | --- |
| YAML 流程难以静态校验 | `FlowParser` 解析 dict（模拟 YAML），校验任务类型、重复 id、未知依赖 |
| 任务依赖与并行关系复杂 | `DAGScheduler` 分层拓扑调度，同组串行、不同组并行，环依赖报错 |
| 任务状态混乱，失败后不知道能否重跑 | `StateMachine` 严格白名单流转：CREATED/RUNNING/SUCCESS/FAILED/RETRYING |
| 瞬时失败导致整条流程中断 | 失败后按 `retry` 自动进入 RETRYING 并重跑，第二次成功 |
| 无法量化每个任务耗时与重试次数 | `ExecutionTracker` 记录耗时、尝试次数、完整状态流转路径 |

## 二、核心架构

```
  dict（模拟 YAML） ──► FlowParser ──► ParsedFlow ──► DAGScheduler
                                           │            │
                                           │      批次列表（可并行）
                                           ▼            ▼
                                     FlowRunner ◄── TaskExecutor
                                           │        python/script/http/ai_agent
                        ┌──────────────────┴──────────────────┐
                        ▼                                     ▼
                 StateMachine（状态白名单+重试）        ExecutionTracker（耗时/路径/统计）
```

关键设计：

- **解析与执行分离**：`FlowParser` 只产出不可变的任务图描述；`TaskExecutor` 只负责单个任务；`FlowRunner` 负责把两者接起来。
- **分层调度**：每轮把「所有依赖已完成」的任务放到同一批；同 group 按注册顺序串行，不同 group 同批并行。DFS 三色标记检测环。
- **重试判定**：任务级 `retry` 与全局 `retry_limit` 取较小值，失败次数超过限制才真正失败并阻塞下游（下游状态保持 CREATED，追踪表标注 BLOCKED）。
- **状态流转可审计**：每步转换都留痕，`path()` 直接输出 `CREATED -> RUNNING -> FAILED -> RETRYING -> RUNNING -> SUCCESS`。

## 三、目录结构

```
kestra/
├── src/
│   ├── __init__.py
│   ├── parser.py     # dict 模拟 YAML：任务节点、流程解析与静态校验
│   ├── scheduler.py  # 分层拓扑调度、组内串行/组间并行、环检测
│   ├── state.py      # 状态机：状态白名单、失败计数、重试判定、流转路径
│   ├── executor.py   # python/script/http/ai_agent 四类任务执行器
│   ├── tracker.py    # 耗时与状态追踪、统计汇总、流转表
│   ├── runner.py     # 流程运行器：串联全部组件
│   └── cli.py        # 命令行演示入口
├── tests/
│   ├── test_kestra.py        # 18 项单元测试
│   └── make_screenshots.py   # 截图生成脚本
├── screenshots/
│   ├── 01-cli-demo.png
│   ├── 02-cycle-demo.png
│   └── 03-unit-tests.png
└── README.md
```

## 四、运行过程（本人实测，Windows + Python 3.13）

### 环境要求

仅 Python 3.8+，无需 pip 安装任何包。生成截图时才需要 Pillow（可选）。

### 步骤 1：运行核心能力演示

```bash
cd kestra
python -m src.cli demo
```

实际输出见截图 `screenshots/01-cli-demo.png`：

![CLI 演示](screenshots/01-cli-demo.png)

演示依次验证五件事：

1. **解析**（dict 模拟 YAML）：6 个任务，类型分布 `ai_agent=1, http=1, python=2, script=2`
2. **分层调度**：`extract → transform/validate（并行）→ load → summarize → notify`
3. **失败重试**：extract 第一次失败，状态流转 `CREATED -> RUNNING -> FAILED -> RETRYING -> RUNNING -> SUCCESS`，尝试 2 次
4. **状态表**：6 个任务全部 SUCCESS，逐条显示最终状态、尝试次数、耗时、流转路径
5. **追踪统计**：`total_tasks=6, executed=6, retried_tasks=1`；AI 摘要输出「数据管道运行稳定…」

### 步骤 2：运行单元测试

```bash
python -m unittest discover -s tests -v
```

实际输出见截图 `screenshots/03-unit-tests.png`：

![单元测试](screenshots/03-unit-tests.png)

18 项测试覆盖流程解析、缺 id/重复 id/未知依赖/未知类型、环检测、并行批次、状态转换与非法跳转、重试上限、四类任务执行、瞬时失败后重试、成功流程、追踪统计、永久失败阻塞下游，全部通过（`Ran 18 tests ... OK`）。

### 步骤 3：验证循环依赖检测（可选）

```bash
python -m src.cli cycle
```

实际输出见截图 `screenshots/02-cycle-demo.png`：

![循环依赖检测](screenshots/02-cycle-demo.png)

```text
循环依赖已拦截: 检测到循环依赖: a -> b
```

### 步骤 4：重新生成截图（可选）

```bash
pip install pillow
"C:/Users/mayuzhou/.workbuddy/binaries/python/envs/default/Scripts/python.exe" tests/make_screenshots.py
```

## 五、扩展自己的任务类型

```python
from src.executor import TaskExecutor
from src.parser import TaskNode

# 在 TaskExecutor.execute() 的 handler 字典中登记新类型，例如 sql：
def _sql(self, task, context):
    return {"type": "sql", "rows": task.params.get("rows", 0)}

# 或在流程定义中加入任务（保持 YAML-like 结构）：
definition = {
    "id": "demo",
    "tasks": [{"id": "pull", "type": "python", "commands": ["sum([1,2,3])"]}],
}
```

> 真实 Kestra 的任务在独立容器里运行；这里用受限 `eval` 与内存模拟保证零依赖、可离线演示。密钥与真实端点请从环境变量读取。

## 六、和原版 Kestra 的差距

这是教学向精简实现，刻意省略了：真正的 YAML 解析与校验（PyYAML / JSON Schema）、Java 插件生态与容器隔离、分布式 worker 与队列、触发器与定时调度、UI 控制台与日志检索、租户与权限体系。保留的是最核心的设计思想——**声明式流程定义 + DAG 分层调度 + 显式状态机 + 自动重试 + 全链路追踪**。代码约 600 行，适合作为理解编排类项目的入口。

## 七、许可

MIT — 可自由使用、修改、商用。
