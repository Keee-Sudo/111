import asyncio
import random
from datetime import datetime
import heapq

# ---------------- Agent 基类 ----------------
class BaseAgent:
    def __init__(self, name):
        self.name = name

    async def run(self, task):
        raise NotImplementedError

# ---------------- 子 Agent ----------------
class DataFetcherAgent(BaseAgent):
    async def run(self, task):
        await asyncio.sleep(random.uniform(0.5, 1.0))
        if random.random() < 0.1:  # 模拟 10% 失败
            raise Exception(f"{self.name} 抓取失败: {task['name']}")
        print(f"[{self.name}] 已抓取数据: {task['name']}")
        return f"数据({task['name']})"

class DataAnalyzerAgent(BaseAgent):
    async def run(self, data):
        await asyncio.sleep(random.uniform(0.5, 1.0))
        print(f"[{self.name}] 完成分析: {data}")
        return f"分析结果({data})"

class ReportGeneratorAgent(BaseAgent):
    async def run(self, analysis):
        await asyncio.sleep(random.uniform(0.5, 1.0))
        print(f"[{self.name}] 报告生成完成: {analysis}")
        return f"报告({analysis})"

# ---------------- 优先级任务队列 ----------------
class PriorityQueue:
    def __init__(self):
        self._queue = []

    def push(self, priority, task):
        heapq.heappush(self._queue, (-priority, task))  # 负号表示高优先级先出

    def pop(self):
        if self._queue:
            return heapq.heappop(self._queue)[1]
        return None

    def __len__(self):
        return len(self._queue)

# ---------------- 主控 Agent ----------------
class Orchestrator:
    def __init__(self, max_retries=2):
        self.fetcher = DataFetcherAgent("数据抓取 Agent")
        self.analyzer = DataAnalyzerAgent("分析 Agent")
        self.reporter = ReportGeneratorAgent("报告生成 Agent")
        self.max_retries = max_retries
        self.completed_tasks = 0

    async def execute_task(self, task):
        retries = 0
        while retries <= self.max_retries:
            try:
                data = await self.fetcher.run(task)
                analysis = await self.analyzer.run(data)
                report = await self.reporter.run(analysis)
                self.completed_tasks += 1
                return report
            except Exception as e:
                retries += 1
                print(f"[重试 {retries}/{self.max_retries}] {e}")
        return f"任务失败: {task['name']}"

    async def run_all(self, tasks):
        queue = PriorityQueue()
        for t in tasks:
            queue.push(t['priority'], t)

        results = []
        while len(queue) > 0:
            task = queue.pop()
            result = await self.execute_task(task)
            results.append(result)
            self.visualize_flow(task['name'], result)
        return results

    def visualize_flow(self, task_name, result):
        print("\n" + "="*30)
        print(f"任务: {task_name}")
        print("[数据抓取 Agent] --> [分析 Agent] --> [报告生成 Agent]")
        print(f"结果: {result}")
        print("="*30 + "\n")

# ---------------- 主程序 ----------------
async def main():
    orchestrator = Orchestrator(max_retries=2)

    tasks = [
        {"name": "任务A", "priority": 5},
        {"name": "任务B", "priority": 10},
        {"name": "任务C", "priority": 3},
        {"name": "任务D", "priority": 7},
        {"name": "任务E", "priority": 1},
    ]

    results = await orchestrator.run_all(tasks)

    print("===== 系统执行完成 =====")
    print(f"总任务数: {len(tasks)}, 完成数: {orchestrator.completed_tasks}")
    print("示例报告结果:", results[0])
    print("系统运行时间:", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))

# 运行
asyncio.run(main())