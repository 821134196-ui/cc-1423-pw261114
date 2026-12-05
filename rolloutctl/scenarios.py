"""对比场景与指标采集。

三类场景：
1. clean：完整发布后回滚 B1，比较 REVERSE / DEPENDENCY 的失联窗口与重复变更
2. crash：发布途中执行器崩溃（含晚回执），新执行器 recover 后续跑
3. concurrent：并发回退，验证 flock 串行化、乐观修订号以及无锁基线的重复变更

指标口径
--------
- outage_ticks：观测钩子逐 tick 采样，所有机房失联 tick 之和（精确，非估算）
- dup_mutations：织物上同一逻辑变更被真实重复执行的次数（无幂等键时出现）
- dedup_replays：幂等重放次数（命中幂等表，织物状态未变）
- blocked：依赖回滚无法安全撤销的变更及原因
"""

from __future__ import annotations

import dataclasses
import json
import os
import threading
import uuid
from typing import Optional

from .fabric import ExecutorCrash, Fabric
from .journal import FileLock, Journal, LockAcquireError
from .plan import (
    DCS,
    INITIAL_VERSION,
    SERVICES,
    Plan,
    build_canonical_plan,
)
from .executor import Executor, RollbackResult


@dataclasses.dataclass
class OutageObserver:
    fabric: Fabric
    per_dc: dict[str, int] = dataclasses.field(default_factory=dict)
    traces: list[tuple[int, tuple[str, ...]]] = dataclasses.field(default_factory=list)

    def __call__(self, tick: int) -> None:
        bad = tuple(self.fabric.unhealthy_dcs())
        if bad:
            self.traces.append((tick, bad))
            for dc in bad:
                self.per_dc[dc] = self.per_dc.get(dc, 0) + 1

    @property
    def total(self) -> int:
        return sum(self.per_dc.values())


def new_fabric(workdir: str, *, idempotent: bool = True,
               crash_after: Optional[str] = None) -> tuple[Fabric, OutageObserver]:
    os.makedirs(workdir, exist_ok=True)
    observer = OutageObserver.__new__(OutageObserver)
    observer.fabric = None  # type: ignore[assignment]
    observer.per_dc = {}
    observer.traces = []
    fabric = Fabric(
        os.path.join(workdir, "fabric.json"),
        os.path.join(workdir, "outbox.jsonl"),
        idempotent=idempotent,
        crash_after=crash_after,
        tick_observer=observer,
    )
    observer.fabric = fabric
    if not os.path.exists(os.path.join(workdir, "fabric.json")):
        fabric.seed(SERVICES, DCS, INITIAL_VERSION, "cfg-v1")
    return fabric, observer


def new_executor(workdir: str, plan: Plan, fabric: Fabric,
                 journal: Journal) -> Executor:
    return Executor(workdir, plan, fabric, journal)


@dataclasses.dataclass
class ScenarioResult:
    scenario: str
    strategy: str
    locked: bool
    idempotent: bool
    outcome: str
    metrics: dict
    events_tail: list[str]
    rollback: Optional[dict] = None
    recovery: Optional[dict] = None


# ---- 场景 1：干净发布后回滚 B1 -------------------------------------------
def run_clean(workdir: str, strategy: str) -> ScenarioResult:
    plan = build_canonical_plan()
    fabric, observer = new_fabric(workdir)
    with Journal(os.path.join(workdir, "journal.jsonl")) as journal:
        ex = new_executor(workdir, plan, fabric, journal)
        ex.execute_plan()
        rb: RollbackResult = ex.rollback(batch_seq=1, strategy=strategy)
        fixed = ex.verify_and_remediate()
        events = ex.events
    return ScenarioResult(
        scenario="clean",
        strategy=strategy,
        locked=True,
        idempotent=True,
        outcome="ok" if not rb.blocked else "blocked",
        metrics={
            "outage_ticks": observer.total,
            "outage_per_dc": dict(observer.per_dc),
            "dup_mutations": fabric.dup_mutations,
            "dedup_replays": fabric.dedup_replays,
            "remediated": len(fixed),
            "final_tick": fabric.state.tick,
        },
        events_tail=events[-12:],
        rollback={
            "reverted": rb.reverted,
            "blocked": rb.blocked,
        },
    )


# ---- 场景 2：中途退出 + 晚回执 -------------------------------------------
def run_crash(workdir: str) -> ScenarioResult:
    plan = build_canonical_plan()
    # 在 B2 第一张 pin 变更提交后崩溃：applied 已落盘，回执尚未入箱
    crash_cid = "b2-pin-dc-a-auth"
    fabric, observer = new_fabric(workdir, crash_after=crash_cid)
    with Journal(os.path.join(workdir, "journal.jsonl")) as journal:
        ex = new_executor(workdir, plan, fabric, journal)
        crashed = False
        try:
            ex.execute_plan()
        except ExecutorCrash:
            crashed = True
        assert crashed, "崩溃注入未生效"

        # 新执行器 = 新进程：从磁盘重建织物（崩溃注入自动失效）与日志
        fabric2, _ = new_fabric(workdir)
        ex2 = new_executor(workdir, plan, fabric2, journal)
        recovery = ex2.recover()
        events = ex2.events

    healthy = not fabric2.unhealthy_dcs()
    return ScenarioResult(
        scenario="crash",
        strategy="-",
        locked=True,
        idempotent=True,
        outcome="recovered" if healthy else "unhealthy",
        metrics={
            "outage_ticks": observer.total,
            "outage_per_dc": dict(observer.per_dc),
            "dup_mutations": fabric2.dup_mutations,
            "dedup_replays": fabric2.dedup_replays,
            "stale_receipts": recovery["stale_receipts"],
            "final_tick": fabric2.state.tick,
        },
        events_tail=events[-12:],
        recovery=recovery,
    )


def run_stale_receipt(workdir: str) -> ScenarioResult:
    """崩溃恢复 + 伪造旧 incarnation 的迟到回执：必须被识别为 stale 并丢弃。

    注入手法：恢复前向持久化 outbox 写一条 tick=1 的回执，而该 cid 当前
    应用态的提交 tick 远大于 1，执行器按 tick 不匹配判定为陈旧。
    """
    plan = build_canonical_plan()
    crash_cid = "b2-pin-dc-a-auth"
    fabric, observer = new_fabric(workdir, crash_after=crash_cid)
    with Journal(os.path.join(workdir, "journal.jsonl")) as journal:
        ex = new_executor(workdir, plan, fabric, journal)
        try:
            ex.execute_plan()
        except ExecutorCrash:
            pass

        # 旧 incarnation 的迟到确认：tick=1 与当前提交 tick 不符。
        # 直接写持久化 outbox，再由新织物实例从磁盘加载，模拟真实重启。
        with open(os.path.join(workdir, "outbox.jsonl"), "a",
                  encoding="utf-8") as f:
            f.write(json.dumps(
                {"cid": crash_cid, "tick": 1,
                 "deliver_at": fabric.state.tick}) + "\n")

        fabric2, _ = new_fabric(workdir)
        assert fabric2.crash_after is None  # 恢复路径上崩溃注入已清除
        ex2 = new_executor(workdir, plan, fabric2, journal)
        recovery = ex2.recover()

    return ScenarioResult(
        scenario="crash+stale",
        strategy="-",
        locked=True,
        idempotent=True,
        outcome="recovered" if not fabric2.unhealthy_dcs() else "unhealthy",
        metrics={
            "outage_ticks": observer.total,
            "outage_per_dc": dict(observer.per_dc),
            "dup_mutations": fabric2.dup_mutations,
            "dedup_replays": fabric2.dedup_replays,
            "stale_receipts": recovery["stale_receipts"],
            "final_tick": fabric2.state.tick,
        },
        events_tail=ex2.events[-12:],
        recovery=recovery,
    )


# ---- 场景 3：并发回退 -----------------------------------------------------
def _rollout_once(workdir: str, idempotent: bool) -> tuple[Plan, Fabric, OutageObserver]:
    plan = build_canonical_plan()
    fabric, observer = new_fabric(workdir, idempotent=idempotent)
    with Journal(os.path.join(workdir, "journal.jsonl")) as journal:
        Executor(workdir, plan, fabric, journal).execute_plan()
    return plan, fabric, observer


def run_concurrent(workdir: str, strategy: str, *, use_lock: bool,
                   idempotent: bool = True) -> ScenarioResult:
    if use_lock:
        return _run_concurrent_locked(workdir, strategy, idempotent)
    return _run_concurrent_stale_views(workdir, strategy, idempotent)


def _run_concurrent_locked(workdir: str, strategy: str,
                           idempotent: bool) -> ScenarioResult:
    """真线程 + flock：两个执行器同时请求回滚同一批次，锁串行化。"""
    plan, fabric, observer = _rollout_once(workdir, idempotent)
    journal_path = os.path.join(workdir, "journal.jsonl")
    lock_path = os.path.join(workdir, "executor.lock")
    errors: list[str] = []
    winner: list[str] = []

    def worker(name: str) -> None:
        lock = FileLock(lock_path)
        try:
            lock.acquire()
        except LockAcquireError as e:
            errors.append(f"{name}: {type(e).__name__}: {e}")
            return
        try:
            with Journal(journal_path) as j:
                Executor(workdir, plan, fabric, j).rollback(
                    batch_seq=2, strategy=strategy)
            winner.append(name)
        except Exception as e:  # noqa: BLE001 - 实验需记录全部失败
            errors.append(f"{name}: {type(e).__name__}: {e}")
        finally:
            lock.release()

    t1 = threading.Thread(target=worker, args=("worker-1",))
    t2 = threading.Thread(target=worker, args=("worker-2",))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    with Journal.read_only(journal_path) as j:
        rb_records = len([r for r in j.records if r["kind"] == "rollback"])

    outcome = ("serialized" if len(winner) == 1 and len(errors) == 1
               else "unexpected")
    return ScenarioResult(
        scenario="concurrent",
        strategy=strategy,
        locked=True,
        idempotent=idempotent,
        outcome=outcome,
        metrics={
            "outage_ticks": observer.total,
            "outage_per_dc": dict(observer.per_dc),
            "dup_mutations": fabric.dup_mutations,
            "dedup_replays": fabric.dedup_replays,
            "winners": len(winner),
            "lock_rejects": len(errors),
            "rb_records": rb_records,
            "final_tick": fabric.state.tick,
        },
        events_tail=errors[-4:],
    )


def _run_concurrent_stale_views(workdir: str, strategy: str,
                                idempotent: bool) -> ScenarioResult:
    """无锁基线：确定性重演针对同一份共享织物的"陈旧视图"竞态。

    织物是共享状态，两个执行器都在看到对方提交前构建好回滚清单（捕获
    同一发布后快照），然后对同一织物先后提交同一批逆变更：
    - 幂等织物：B 的每个逆变更命中 cid 幂等表 -> dedup_replays，状态不变
    - 无幂等键织物：B 的逆变更被真实再执行一遍 -> dup_mutations（重复变更）
    用确定性交错代替线程调度，结果可复现。
    """
    plan, fabric, observer = _rollout_once(workdir, idempotent)
    journal_path = os.path.join(workdir, "journal.jsonl")

    with Journal(journal_path) as journal:
        # 两个执行器在任一方提交前各自构建状态（都看到完整发布后的同一快照）
        ex_a = Executor(workdir, plan, fabric, journal)
        ex_b = Executor(workdir, plan, fabric, journal)
        rb_a = ex_a.rollback(batch_seq=2, strategy=strategy)
        # B 持陈旧视图，在 A 已提交后仍按自己的清单提交同一批逆变更
        rb_b = ex_b.rollback(batch_seq=2, strategy=strategy)

    with Journal.read_only(journal_path) as j:
        rb_records = len([r for r in j.records if r["kind"] == "rollback"])

    overlap = len(set(rb_a.reverted) & set(rb_b.reverted))
    return ScenarioResult(
        scenario="concurrent",
        strategy=strategy,
        locked=False,
        idempotent=idempotent,
        outcome="raced-stale-views",
        metrics={
            # 回滚 B2 只把 pin 切回仍活跃的 v1，不产生失联
            "outage_ticks": observer.total,
            "outage_per_dc": dict(observer.per_dc),
            # 幂等时 B 的重复请求全部去重；无幂等键时全部计为真实重复变更
            "dup_mutations": fabric.dup_mutations,
            "dedup_replays": fabric.dedup_replays,
            "overlap_changes": overlap,
            "winners": 2,
            "lock_rejects": 0,
            "rb_records": rb_records,
            "final_tick": fabric.state.tick,
        },
        events_tail=[
            f"A 撤销 {len(rb_a.reverted)} 项",
            f"B 持陈旧视图重复提交，去重 {fabric.dedup_replays} / "
            f"重复变更 {fabric.dup_mutations}",
        ],
    )


# ---- 总控：跑完整对比 -----------------------------------------------------
def run_suite(base_dir: str) -> list[ScenarioResult]:
    results: list[ScenarioResult] = []
    uid = uuid.uuid4().hex[:8]

    for strategy in ("REVERSE", "DEPENDENCY"):
        d = os.path.join(base_dir, f"{uid}-clean-{strategy.lower()}")
        results.append(run_clean(d, strategy))

    results.append(run_crash(os.path.join(base_dir, f"{uid}-crash")))
    results.append(run_stale_receipt(os.path.join(base_dir, f"{uid}-crash-stale")))

    # 并发：加锁（两种策略各一）+ 无锁基线（暴露重复变更/双重回滚）
    results.append(run_concurrent(
        os.path.join(base_dir, f"{uid}-concurrent-lock-reverse"),
        "REVERSE", use_lock=True))
    results.append(run_concurrent(
        os.path.join(base_dir, f"{uid}-concurrent-lock-dep"),
        "DEPENDENCY", use_lock=True))
    results.append(run_concurrent(
        os.path.join(base_dir, f"{uid}-concurrent-nolock-reverse"),
        "REVERSE", use_lock=False, idempotent=False))
    results.append(run_concurrent(
        os.path.join(base_dir, f"{uid}-concurrent-nolock-dep"),
        "DEPENDENCY", use_lock=False))
    return results
