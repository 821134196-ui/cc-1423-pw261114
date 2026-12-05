"""分机房配置变更工具 rolloutctl。

模块划分：
- model:    变更单 / 变更类型 / 回执
- plan:     批次与变更计划（含标准拓扑构造器）
- journal:  只追加 JSONL 日志与文件锁
- fabric:   机房织物模拟（共享服务能力版本、机房 pin、本地配置、回执 outbox）
- state:    从日志重建执行器状态
- executor: 滚动发布、崩溃恢复、两种回滚策略
- scenarios:对比场景与指标采集
"""

__all__ = ["model", "plan", "journal", "fabric", "state", "executor", "scenarios"]
