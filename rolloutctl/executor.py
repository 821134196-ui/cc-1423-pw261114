"""执行器：滚动发布、崩溃恢复与两种回滚策略。

持久化契约
----------
每次对织物的变更前后都写日志：intent（含 incarnation、乐观修订号）
-> fabric.apply -> applied -> 回执落账 receipt。执行器崩溃后，新执行器
凭同一工作目录里的日志 + 织物快照重建状态，按"先回执、再对账、后续跑"
的顺序恢复。

回滚策略
--------
- REVERSE：逆序回滚。对批次内变更 LIFO 取 inverse 直接提交，不做依赖检查。
- DEPENDENCY：按依赖能力回滚。提交前在织物快照上模拟逆变更，只有不破坏
  任何在役机房 pin 的逆变更才允许提交；做不动的变更记为 blocked 并保留。
"""

from __future__ import annotations

import dataclasses
import uuid

from .fabric import ExecutorCrash, Fabric
from .journal import Journal
from .model import Change, ChangeType
from .plan import Plan
from .state import RebuiltState, rebuild


class RollbackBlocked(RuntimeError):
    """依赖能力回滚存在无法安全撤销的变更，或乐观栅栏检测到并发提交。"""


@dataclasses.dataclass
class RollbackResult:
    strategy: str
    reverted: list[str]
    blocked: list[dict]
    revision: int


class Executor:
    def __init__(self, workdir: str, plan: Plan, fabric: Fabric,
                 journal: Journal) -> None:
        self.workdir = workdir
        self.plan = plan
        self.fabric = fabric
        self.journal = journal
        self.incarnation = uuid.uuid4().hex[:8]
        self.events: list[str] = []
        self.state: RebuiltState = rebuild(journal.records, plan.all_changes)

    def log(self, msg: str) -> None:
        line = f"[tick={self.fabric.state.tick} inc={self.incarnation[:6]}] {msg}"
        self.events.append(line)

    # ---- 乐观并发 --------------------------------------------------------
    def _next_revision(self) -> int:
        return self.state.revision + 1

    def _rollback_records(self) -> list[dict]:
        return [r for r in self.journal.records if r["kind"] == "rollback"]

    def begin_fence(self) -> int:
        """栅栏令牌：返回当前已提交回滚记录数。"""
        return len(self._rollback_records())

    def check_fence(self, token: int) -> None:
        """只把*其他执行器*提交的回滚记录视为冲突；本执行器自己的记录放行。"""
        foreign = [
            r for r in self._rollback_records()[token:]
            if r.get("incarnation") != self.incarnation
        ]
        if foreign:
            raise RollbackBlocked(
                f"乐观栅栏冲突: 检测到其他执行器的回滚记录 seq={foreign[0]['seq']}"
            )

    def _refresh(self) -> None:
        self.state = rebuild(self.journal.records, self.plan.all_changes)

    # ---- 单变更应用（含意图/应用/回执三阶段日志） ------------------------
    def _apply_change(self, change: Change) -> None:
        st = self.state
        inc = st.intent_inc.get(change.cid, 0) + 1
        revision = self._next_revision()
        self.journal.append(
            "intent", cid=change.cid, inc=inc, revision=revision,
            change=change.to_dict(),
        )
        self._refresh()
        self.log(f"意图 {change.cid} ({change.ctype.value}) inc={inc}")
        try:
            receipt = self.fabric.apply(change)
        except ExecutorCrash:
            # 织物已提交并落盘，执行器随之消失；由新执行器恢复
            self.log(f"崩溃! {change.cid} 已提交但回执未入箱")
            raise
        self.journal.append(
            "applied", cid=change.cid, tick=receipt.tick, inc=inc
        )
        self._refresh()
        self.log(f"已提交 {change.cid}")

    def _drain_receipts(self) -> None:
        """领取 outbox 到期回执，按 incarnation 区分有效/陈旧。"""
        for receipt in self.fabric.drain_receipts():
            self._record_receipt(receipt)

    def _record_receipt(self, receipt) -> None:
        cid = receipt.cid
        current_inc = self.state.intent_inc.get(cid, 0)
        # 基准优先取日志重建的 applied tick；崩溃窗口下日志可能只有 intent，
        # 退而取织物持久化幂等表里的提交 tick（新执行器从磁盘加载，可信）
        current_tick = self.state.applied_tick.get(
            cid, self.fabric.state.applied_cids.get(cid))
        stale = current_tick is not None and receipt.tick != current_tick
        self.journal.append(
            "receipt", cid=cid, tick=receipt.tick, inc=current_inc, stale=stale
        )
        if stale:
            self.log(f"丢弃陈旧回执 {cid} tick={receipt.tick}（当前 {current_tick}）")
        else:
            self.log(f"回执确认 {cid} tick={receipt.tick}")
        self._refresh()

    def _wait_acked(self, cids: list[str]) -> None:
        """推进逻辑时钟直到给定 cid 全部拿到有效回执。"""
        pending = [c for c in cids if c not in self.state.acked]
        while pending:
            self.fabric.advance(1)
            self._drain_receipts()
            pending = [c for c in pending if c not in self.state.acked]

    # ---- 滚动发布 --------------------------------------------------------
    def execute_plan(self) -> None:
        for batch in self.plan.batches:
            cids: list[str] = []
            for change in batch.changes:
                if self.state.is_active(change.cid) and change.cid in self.state.acked:
                    self.log(f"跳过已完成 {change.cid}")
                    continue
                self._apply_change(change)
                cids.append(change.cid)
            self._wait_acked(cids)
            self.journal.append("marker", marker="batch-done", batch=batch.seq)
            self.log(f"批次 B{batch.seq} 完成: {batch.name}")

    # ---- 崩溃恢复 --------------------------------------------------------
    def recover(self) -> dict:
        """新执行器接管，按"晚回执 -> 织物对账 -> 续跑"顺序恢复。

        崩溃可能发生在两个窗口：
        - intent 之后、fabric.apply 完成之前：织物幂等表无该 cid，安全重放
        - fabric.apply 完成之后、applied 日志之前：织物已提交（幂等表有
          该 cid），日志只有 intent；对账时识别为"已提交未确认"，幂等重放
          取回回执，而不是当作新变更。
        """
        self.log("恢复 1/3: 领取持久化 outbox 中的晚回执")
        st = self.state
        plan_cids = {c.cid: c for c in self.plan.all_changes}
        # 先拍快照：陈旧回执落账后会刷新 valid_acked，必须在 drain 之前确定候选
        candidates = [
            cid for cid in st.intent_inc
            if cid in plan_cids and cid not in st.valid_acked
        ]
        for _item in self.fabric.pending_receipts():
            self.fabric.advance(1)
        self._drain_receipts()

        self.log("恢复 2/3: 与织物幂等表对账，重放已声明未确认的变更")
        replayed: list[str] = []
        fabric_committed: list[str] = []
        for cid in candidates:
            if cid in self.fabric.state.applied_cids:
                fabric_committed.append(cid)
            self._apply_change(plan_cids[cid])  # 幂等命中或首次应用
            replayed.append(cid)
        self._drain_receipts()
        if fabric_committed:
            self.log(f"对账确认织物已提交: {fabric_committed}")

        self.log("恢复 3/3: 续跑未完成的批次")
        self.execute_plan()
        return {
            "replayed": replayed,
            "fabric_committed": fabric_committed,
            "stale_receipts": len(self.state.stale_receipts),
            "dedup_replays": self.fabric.dedup_replays,
            "dup_mutations": self.fabric.dup_mutations,
        }

    # ---- 回滚 ------------------------------------------------------------
    def rollback(self, batch_seq: int, strategy: str) -> RollbackResult:
        assert strategy in ("REVERSE", "DEPENDENCY")
        changes = [c for c in self.plan.all_changes
                   if c.batch == batch_seq and self.state.is_active(c.cid)]
        if not changes:
            return RollbackResult(strategy, [], [], self.state.revision)

        fence = self.begin_fence()
        if strategy == "REVERSE":
            result = self._rollback_reverse(changes, fence)
        else:
            result = self._rollback_dependency(changes, fence)

        # 逆变更同样需要回执闭环
        inv_cids = [f"{c}#rb" for c in result.reverted]
        self._wait_acked(inv_cids)
        return result

    def _commit_inverse(self, change: Change) -> None:
        inv = change.inverse()
        self._apply_change(inv)

    def _rollback_reverse(self, changes: list[Change],
                          fence: int) -> RollbackResult:
        reverted: list[str] = []
        # LIFO：批次内最后提交的先撤
        for change in reversed(changes):
            self.check_fence(fence)
            self.log(f"[逆序回滚] 撤销 {change.cid}（不做依赖检查）")
            self._commit_inverse(change)
            reverted.append(change.cid)
        revision = self._next_revision()
        self.journal.append(
            "rollback", strategy="REVERSE", revision=revision,
            incarnation=self.incarnation, reverted=reverted, blocked=[],
        )
        self._refresh()
        return RollbackResult("REVERSE", reverted, [], revision)

    def _rollback_dependency(self, changes: list[Change],
                             fence: int) -> RollbackResult:
        reverted: list[str] = []
        blocked: list[dict] = []
        seen_blocked: set[str] = set()
        # 定点迭代：每撤掉一个，后续变更的安全性可能变化，直到一轮无进展
        remaining = list(reversed(changes))
        progressed = True
        while remaining and progressed:
            progressed = False
            still: list[Change] = []
            for change in remaining:
                self.check_fence(fence)
                safe, reason = self._safety_check(change)
                if safe:
                    self.log(f"[依赖回滚] 安全撤销 {change.cid}")
                    self._commit_inverse(change)
                    reverted.append(change.cid)
                    progressed = True
                else:
                    self.log(f"[依赖回滚] 阻塞 {change.cid}: {reason}")
                    if change.cid not in seen_blocked:
                        seen_blocked.add(change.cid)
                        blocked.append({"cid": change.cid, "reason": reason})
                    still.append(change)
            remaining = still
        revision = self._next_revision()
        self.journal.append(
            "rollback", strategy="DEPENDENCY", revision=revision,
            incarnation=self.incarnation, reverted=reverted, blocked=blocked,
        )
        self._refresh()
        return RollbackResult("DEPENDENCY", reverted, blocked, revision)

    def _safety_check(self, change: Change) -> tuple[bool, str]:
        """在织物快照上模拟逆变更，检查是否破坏在役机房 pin。"""
        st = self.fabric.state
        inv = change.inverse()
        if inv.ctype is ChangeType.SHARED_DOWN:
            for dc, pins in st.pins.items():
                if pins.get(change.target) == change.value:
                    return False, f"{dc} 仍 pin {change.target}@{change.value}"
            return True, "无机房依赖该能力版本"
        if inv.ctype is ChangeType.DC_PIN:
            # 回到旧版本：旧版本必须仍在活跃集合中
            assert inv.service is not None
            if inv.value not in st.active.get(inv.service, []):
                return False, f"{inv.service}@{inv.value} 已下线，无处可回"
            return True, f"可回退到 {inv.service}@{inv.value}"
        if inv.ctype is ChangeType.DC_LOCAL:
            return True, "本地配置无共享依赖"
        # SHARED_UP 的逆在本计划里不会出现（回滚目标是已应用变更）
        return True, ""

    # ---- 漂移核验与补救 --------------------------------------------------
    def verify_and_remediate(self) -> list[str]:
        """核验全部机房健康；失联则 fix-forward 到在役状态。

        两类漂移都修：
        - 共享能力被撤但机房仍 pin 该版本 -> 重新发布能力
        - 本地配置被回退/清空 -> 按计划重新应用本地配置变更

        补救用独立的 #fix-N cid：原 cid 已走过"应用->回滚"完整生命周期，
        复用它会被织物幂等表短路而无法真正修复状态。
        """
        fixed: list[str] = []
        fix_seq = 0

        def reapply(change: Change, why: str) -> None:
            nonlocal fix_seq
            fix_seq += 1
            fix = dataclasses.replace(
                change, cid=f"{change.cid}#fix{fix_seq}", note=f"补救:{why}"
            )
            self.log(f"[补救] {why} -> {fix.cid}")
            self._apply_change(fix)
            fixed.append(fix.cid)

        for dc in self.fabric.unhealthy_dcs():
            for svc, ver in self.fabric.state.pins[dc].items():
                if ver not in self.fabric.state.active.get(svc, []):
                    up = next(
                        c for c in self.plan.all_changes
                        if c.ctype is ChangeType.SHARED_UP
                        and c.target == svc and c.value == ver
                    )
                    reapply(up, f"{dc} 失联: 重新发布 {svc}@{ver}")
            if not self.fabric.state.local.get(dc):
                local = next(
                    c for c in self.plan.all_changes
                    if c.ctype is ChangeType.DC_LOCAL and c.target == dc
                )
                reapply(local, f"{dc} 失联: 恢复本地配置 {local.value}")
        if fixed:
            self._wait_acked(fixed)
        return fixed
