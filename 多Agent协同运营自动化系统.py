#!/usr/bin/env python3
"""
多Agent协同运营自动化系统
模拟场景：服务器集群监控 -> 异常检测与分析 -> 自动修复 -> 报告生成
Agent类型：MonitorAgent, AnalyzerAgent, ExecutorAgent, ReportAgent
协调器：Coordinator 管理消息队列和Agent生命周期
"""

import threading
import queue
import time
import random
import logging
import uuid
import json
from datetime import datetime
from enum import Enum
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

# ---------- 日志配置 ----------
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s',
    handlers=[logging.StreamHandler()]
)
logger = logging.getLogger("MultiAgentOps")

# ---------- 消息类型定义 ----------
class MsgType(Enum):
    METRICS = "metrics"               # 监控指标
    ALERT = "alert"                   # 告警
    TASK = "task"                     # 修复任务
    TASK_RESULT = "task_result"       # 任务结果
    REPORT = "report"                 # 报告数据
    SHUTDOWN = "shutdown"             # 关闭信号

@dataclass
class Message:
    """统一消息格式"""
    msg_id: str = field(default_factory=lambda: str(uuid.uuid4())[:8])
    msg_type: MsgType = MsgType.METRICS
    source: str = ""
    target: Optional[str] = None      # 指定接收Agent名，None为广播
    payload: Dict[str, Any] = field(default_factory=dict)
    timestamp: str = field(default_factory=lambda: datetime.now().isoformat())

# ---------- Agent基类 ----------
class BaseAgent(threading.Thread):
    """Agent基类：每个Agent是一个独立线程，通过队列通信"""
    def __init__(self, name: str, coordinator: 'Coordinator', 
                 in_queue: queue.Queue, out_queues: Dict[str, queue.Queue]):
        super().__init__(name=name, daemon=True)
        self.name = name
        self.coordinator = coordinator
        self.in_queue = in_queue
        self.out_queues = out_queues  # 可向其他Agent发消息的队列集合
        self._stop_event = threading.Event()
        logger.info(f"Agent [{self.name}] initialized")

    def stop(self):
        """优雅停止"""
        self._stop_event.set()

    def send_message(self, target: str, msg: Message):
        """向指定Agent发送消息"""
        if target in self.out_queues:
            msg.source = self.name
            msg.target = target
            self.out_queues[target].put(msg)
            logger.debug(f"{self.name} -> {target}: {msg.msg_type.value}")
        else:
            logger.warning(f"{self.name} cannot find target {target}")

    def broadcast(self, msg: Message, exclude_self: bool = True):
        """向所有Agent广播消息"""
        for agent_name, q in self.out_queues.items():
            if exclude_self and agent_name == self.name:
                continue
            msg_copy = Message(
                msg_id=msg.msg_id, msg_type=msg.msg_type,
                source=self.name, target=agent_name,
                payload=msg.payload.copy(), timestamp=msg.timestamp
            )
            q.put(msg_copy)

    def run(self):
        """主循环，子类需实现process_message"""
        logger.info(f"Agent [{self.name}] started")
        while not self._stop_event.is_set():
            try:
                msg = self.in_queue.get(timeout=1)
                if msg.msg_type == MsgType.SHUTDOWN:
                    logger.info(f"Agent [{self.name}] received SHUTDOWN, exiting")
                    break
                self.process_message(msg)
                self.in_queue.task_done()
            except queue.Empty:
                continue
        logger.info(f"Agent [{self.name}] stopped")

    def process_message(self, msg: Message):
        """子类重写此方法处理消息"""
        pass

# ---------- 具体Agent实现 ----------
class MonitorAgent(BaseAgent):
    """监控Agent：定期采集服务器指标（CPU、内存、磁盘）并发送"""
    def __init__(self, name: str, coordinator: 'Coordinator', 
                 in_queue: queue.Queue, out_queues: Dict[str, queue.Queue],
                 servers: List[str], interval: float = 3.0):
        super().__init__(name, coordinator, in_queue, out_queues)
        self.servers = servers
        self.interval = interval

    def collect_metrics(self, server: str) -> Dict:
        """模拟采集指标，偶尔产生异常值"""
        cpu = random.randint(10, 95) 
        mem = random.randint(20, 90)
        disk = random.randint(30, 85)
        # 10%概率产生高CPU告警
        if random.random() < 0.3:
            cpu = random.randint(90, 99)
        return {"server": server, "cpu": cpu, "memory": mem, "disk": disk}

    def run(self):
        logger.info(f"MonitorAgent [{self.name}] started, monitoring servers: {self.servers}")
        while not self._stop_event.is_set():
            for server in self.servers:
                if self._stop_event.is_set():
                    break
                metrics = self.collect_metrics(server)
                msg = Message(
                    msg_type=MsgType.METRICS,
                    source=self.name,
                    payload=metrics
                )
                # 指标发送给AnalyzerAgent
                self.send_message("AnalyzerAgent", msg)
                logger.info(f"[{self.name}] Metrics collected from {server}: CPU={metrics['cpu']}%, MEM={metrics['memory']}%, DISK={metrics['disk']}%")
            # 等待下一个采集周期
            self._stop_event.wait(self.interval)
        logger.info(f"MonitorAgent [{self.name}] stopped")

    def process_message(self, msg: Message):
        # MonitorAgent不接收业务消息（除SHUTDOWN外）
        pass

class AnalyzerAgent(BaseAgent):
    """分析Agent：接收指标，根据规则判断是否生成告警"""
    THRESHOLDS = {
        "cpu": 90,
        "memory": 85,
        "disk": 90
    }

    def process_message(self, msg: Message):
        if msg.msg_type != MsgType.METRICS:
            return
        payload = msg.payload
        server = payload.get("server")
        alerts = []
        for metric, threshold in self.THRESHOLDS.items():
            value = payload.get(metric)
            if value and value > threshold:
                alerts.append({
                    "server": server,
                    "metric": metric,
                    "value": value,
                    "threshold": threshold,
                    "severity": "critical" if value > threshold + 5 else "warning"
                })
        if alerts:
            for alert in alerts:
                alert_msg = Message(
                    msg_type=MsgType.ALERT,
                    source=self.name,
                    payload=alert
                )
                # 告警发给执行Agent和报告Agent
                self.send_message("ExecutorAgent", alert_msg)
                self.send_message("ReportAgent", alert_msg)
                logger.warning(f"[{self.name}] ALERT: {server} {alert['metric']} is {alert['value']}% (threshold {threshold}%)")

class ExecutorAgent(BaseAgent):
    """执行Agent：收到告警后自动执行修复任务，并反馈结果"""
    def process_message(self, msg: Message):
        if msg.msg_type != MsgType.ALERT:
            return
        alert = msg.payload
        server = alert["server"]
        metric = alert["metric"]
        logger.info(f"[{self.name}] Executing remediation for {server} {metric} high usage")

        # 模拟修复动作
        time.sleep(random.uniform(1, 2))
        success = random.random() > 0.2  # 80%成功率
        result = {
            "server": server,
            "action": f"restart_{metric}_service",
            "success": success,
            "detail": f"Service restarted for {metric}" if success else f"Failed to restart {metric} service"
        }
        task_result = Message(
            msg_type=MsgType.TASK_RESULT,
            source=self.name,
            payload=result
        )
        # 发送结果给报告Agent
        self.send_message("ReportAgent", task_result)
        logger.info(f"[{self.name}] Remediation result: {result}")

class ReportAgent(BaseAgent):
    """报告Agent：收集所有事件，定期输出汇总报告"""
    def __init__(self, name: str, coordinator: 'Coordinator', 
                 in_queue: queue.Queue, out_queues: Dict[str, queue.Queue]):
        super().__init__(name, coordinator, in_queue, out_queues)
        self.events: List[Dict] = []  # 存储所有事件记录
        self.report_interval = 10.0   # 每10秒输出一次报告
        self.last_report_time = time.time()

    def process_message(self, msg: Message):
        # 记录所有消息事件（除SHUTDOWN）
        event = {
            "timestamp": msg.timestamp,
            "type": msg.msg_type.value,
            "source": msg.source,
            "payload": msg.payload
        }
        self.events.append(event)
        logger.debug(f"[{self.name}] Recorded event: {event['type']} from {event['source']}")

    def run(self):
        logger.info(f"ReportAgent [{self.name}] started")
        while not self._stop_event.is_set():
            try:
                msg = self.in_queue.get(timeout=1)
                if msg.msg_type == MsgType.SHUTDOWN:
                    self.generate_final_report()
                    break
                self.process_message(msg)
                self.in_queue.task_done()
            except queue.Empty:
                pass

            # 定期输出中间报告
            if time.time() - self.last_report_time > self.report_interval:
                self.generate_interim_report()
                self.last_report_time = time.time()

        logger.info(f"ReportAgent [{self.name}] stopped")

    def generate_interim_report(self):
        """生成中间汇总报告"""
        alert_count = sum(1 for e in self.events if e['type'] == 'alert')
        task_count = sum(1 for e in self.events if e['type'] == 'task_result')
        success_count = sum(1 for e in self.events if e['type'] == 'task_result' and e['payload'].get('success'))
        logger.info("=" * 50)
        logger.info(f"[REPORT] INTERIM REPORT at {datetime.now().isoformat()}")
        logger.info(f"  Total events recorded: {len(self.events)}")
        logger.info(f"  Alerts generated: {alert_count}")
        logger.info(f"  Remediation tasks executed: {task_count} (success: {success_count})")
        logger.info("=" * 50)

    def generate_final_report(self):
        """最终报告，输出全部事件摘要"""
        logger.info("=" * 50)
        logger.info("[REPORT] FINAL SUMMARY REPORT")
        logger.info(f"  Total events: {len(self.events)}")
        servers = set()
        for e in self.events:
            srv = e['payload'].get('server')
            if srv:
                servers.add(srv)
        logger.info(f"  Servers involved: {servers}")
        # 保存为JSON文件
        with open("ops_report.json", "w") as f:
            json.dump(self.events, f, indent=2, default=str)
        logger.info("  Detailed events saved to ops_report.json")
        logger.info("=" * 50)

# ---------- 协调器 ----------
class Coordinator:
    """协调器：创建并管理所有Agent的队列、启动和停止"""
    def __init__(self, servers: List[str], monitor_interval: float = 3.0):
        self.servers = servers
        self.monitor_interval = monitor_interval
        self.agents: Dict[str, BaseAgent] = {}
        self.queues: Dict[str, queue.Queue] = {}
        self._setup_agents()

    def _setup_agents(self):
        """初始化所有Agent及其通信队列"""
        agent_classes = {
            "MonitorAgent": MonitorAgent,
            "AnalyzerAgent": AnalyzerAgent,
            "ExecutorAgent": ExecutorAgent,
            "ReportAgent": ReportAgent
        }
        # 为每个Agent创建输入队列
        for name in agent_classes:
            self.queues[name] = queue.Queue()

        # 创建Agent实例，传入所有输出队列（使Agent可以相互通信）
        out_queues = self.queues  # 所有队列的引用
        self.agents["MonitorAgent"] = MonitorAgent(
            "MonitorAgent", self, self.queues["MonitorAgent"], out_queues,
            servers=self.servers, interval=self.monitor_interval
        )
        self.agents["AnalyzerAgent"] = AnalyzerAgent(
            "AnalyzerAgent", self, self.queues["AnalyzerAgent"], out_queues
        )
        self.agents["ExecutorAgent"] = ExecutorAgent(
            "ExecutorAgent", self, self.queues["ExecutorAgent"], out_queues
        )
        self.agents["ReportAgent"] = ReportAgent(
            "ReportAgent", self, self.queues["ReportAgent"], out_queues
        )

    def start(self):
        """启动所有Agent线程"""
        logger.info("Coordinator starting all agents...")
        for agent in self.agents.values():
            agent.start()

    def stop(self):
        """优雅停止所有Agent"""
        logger.info("Coordinator initiating shutdown...")
        # 先发送SHUTDOWN消息给所有Agent
        shutdown_msg = Message(msg_type=MsgType.SHUTDOWN, source="Coordinator")
        for agent_name, q in self.queues.items():
            q.put(shutdown_msg)

        # 等待所有线程结束
        for agent in self.agents.values():
            agent.join(timeout=5)
        logger.info("All agents stopped. System shutdown complete.")

    def run(self, duration: float = 20.0):
        """运行指定时长后自动停止"""
        self.start()
        try:
            time.sleep(duration)
        except KeyboardInterrupt:
            logger.info("Interrupted by user")
        finally:
            self.stop()

# ---------- 主程序 ----------
if __name__ == "__main__":
    # 模拟5台服务器的集群
    SERVER_LIST = ["web-01", "web-02", "db-01", "db-02", "cache-01"]
    
    logger.info("===== Multi-Agent Operational Automation System =====")
    logger.info(f"Monitored servers: {SERVER_LIST}")
    
    coordinator = Coordinator(servers=SERVER_LIST, monitor_interval=3.0)
    # 运行30秒（可根据需要调整）
    coordinator.run(duration=30)
    
    logger.info("System terminated. Check ops_report.json for detailed logs.")