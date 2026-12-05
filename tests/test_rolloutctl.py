import os
import shutil
import tempfile
import unittest

from rolloutctl.fabric import ExecutorCrash
from rolloutctl.journal import FileLock, Journal, LockAcquireError
from rolloutctl.model import ChangeType
from rolloutctl.plan import (
    DCS,
    INITIAL_VERSION,
    build_canonical_plan,
)
from rolloutctl.scenarios import (
    new_fabric,
    run_clean,
    run_concurrent,
    run_crash,
    run_stale_receipt,
)
from rolloutctl.executor import Executor
from rolloutctl.state import rebuild


class ModelTests(unittest.TestCase):
    def test_inverse_pin_goes_back_to_old_version(self):
        plan = build_canonical_plan()
        pin = next(c for c in plan.all_changes if c.cid == "b2-pin-dc-a-auth")
        inv = pin.inverse()
        self.assertEqual(inv.ctype, ChangeType.DC_PIN)
        self.assertEqual(inv.value, INITIAL_VERSION)
        self.assertEqual(inv.cid, "b2-pin-dc-a-auth#rb")
        self.assertEqual(inv.deps, ("auth@v1",))
        # 逆变更再取逆不应产生新 id
        self.assertEqual(inv.inverse().cid, "b2-pin-dc-a-auth#rb#rb")

    def test_inverse_shared_up_is_down(self):
        plan = build_canonical_plan()
        up = next(c for c in plan.all_changes if c.cid == "b1-up-auth")
        inv = up.inverse()
        self.assertEqual(inv.ctype, ChangeType.SHARED_DOWN)
        self.assertEqual(inv.target, "auth")
        self.assertEqual(inv.value, "v2")


class FabricTests(unittest.TestCase):
    def setUp(self):
        self.wd = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.wd, ignore_errors=True)

    def test_idempotent_replay_does_not_mutate(self):
        fabric, _ = new_fabric(self.wd)
        plan = build_canonical_plan()
        change = plan.all_changes[0]
        fabric.apply(change)
        fabric.apply(change)
        self.assertEqual(fabric.dup_mutations, 0)
        self.assertEqual(fabric.dedup_replays, 1)
        self.assertEqual(fabric.state.applied_cids[change.cid], 2 - 1)

    def test_non_idempotent_fabric_counts_duplicate_mutation(self):
        fabric, _ = new_fabric(self.wd)
        fabric.idempotent = False
        plan = build_canonical_plan()
        change = next(c for c in plan.all_changes
                      if c.ctype is ChangeType.DC_LOCAL)
        fabric.apply(change)
        fabric.apply(change)
        self.assertEqual(fabric.dup_mutations, 1)

    def test_health_detects_missing_capability(self):
        fabric, _ = new_fabric(self.wd)
        self.assertEqual(fabric.unhealthy_dcs(), [])
        fabric.state.active["auth"].remove("v1")
        self.assertIn("dc-a", fabric.unhealthy_dcs())

    def test_crash_persists_apply_but_holds_receipt(self):
        fabric, _ = new_fabric(self.wd, crash_after="b1-local-dc-a")
        plan = build_canonical_plan()
        change = next(c for c in plan.all_changes if c.cid == "b1-local-dc-a")
        with self.assertRaises(ExecutorCrash):
            fabric.apply(change)
        # 新织物实例从磁盘恢复：变更已在，回执 outbox 为空
        fabric2, _ = new_fabric(self.wd)
        self.assertIn("b1-local-dc-a", fabric2.state.applied_cids)
        self.assertEqual(fabric2.outbox, [])


class RolloutAndRollbackTests(unittest.TestCase):
    def setUp(self):
        self.wd = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.wd, ignore_errors=True)

    def _execute(self, wd):
        plan = build_canonical_plan()
        fabric, observer = new_fabric(wd)
        with Journal(os.path.join(wd, "journal.jsonl")) as journal:
            ex = Executor(wd, plan, fabric, journal)
            ex.execute_plan()
            self.assertEqual(fabric.unhealthy_dcs(), [])
        return plan, fabric, observer

    def test_full_rollout_healthy_and_receipts_closed(self):
        plan, fabric, observer = self._execute(self.wd)
        self.assertEqual(observer.total, 0)  # 发布全程零失联
        j = Journal.read_only(os.path.join(self.wd, "journal.jsonl"))
        st = rebuild(j.records, plan.all_changes)
        self.assertEqual(set(st.acked), {c.cid for c in plan.all_changes})

    def test_reverse_rollback_breaks_new_dcs_and_remediation(self):
        plan, fabric, observer = self._execute(self.wd)
        with Journal(os.path.join(self.wd, "journal.jsonl")) as journal:
            ex = Executor(self.wd, plan, fabric, journal)
            rb = ex.rollback(batch_seq=1, strategy="REVERSE")
            # 逆序回滚不看依赖：SHARED_DOWN 全部执行
            self.assertEqual(rb.blocked, [])
            self.assertTrue(any("b1-up" in c for c in rb.reverted))
            # 四个 v2 机房全部失联（共享能力被撤，pin 悬空）
            self.assertEqual(set(fabric.unhealthy_dcs()), set(DCS))
            fixed = ex.verify_and_remediate()
            self.assertEqual(fabric.unhealthy_dcs(), [])
            # 补救 = 重新发布两个被撤掉的共享服务 v2（fix-forward，独立 cid）
            self.assertEqual(sorted(fixed),
                             ["b1-up-auth#fix1", "b1-up-quota#fix2"])
        self.assertGreater(observer.total, 0)

    def test_dependency_rollback_blocks_capability_removal(self):
        plan, fabric, observer = self._execute(self.wd)
        with Journal(os.path.join(self.wd, "journal.jsonl")) as journal:
            ex = Executor(self.wd, plan, fabric, journal)
            rb = ex.rollback(batch_seq=1, strategy="DEPENDENCY")
        blocked_cids = {b["cid"] for b in rb.blocked}
        self.assertEqual(blocked_cids, {"b1-up-auth", "b1-up-quota"})
        # 本地配置无共享依赖，全部安全撤销
        self.assertEqual(
            sorted(rb.reverted),
            sorted(c.cid for c in plan.all_changes
                   if c.ctype is ChangeType.DC_LOCAL),
        )
        # 关键结论：依赖回滚零失联、零重复变更
        self.assertEqual(observer.total, 0)
        self.assertEqual(fabric.dup_mutations, 0)
        self.assertEqual(fabric.unhealthy_dcs(), [])

    def test_dependency_rollback_releases_after_pins_reverted(self):
        # 先回滚 B2/B3（pin 回 v1），再回滚 B1 时 SHARED_DOWN 应放行
        plan, fabric, _ = self._execute(self.wd)
        with Journal(os.path.join(self.wd, "journal.jsonl")) as journal:
            ex = Executor(self.wd, plan, fabric, journal)
            ex.rollback(batch_seq=3, strategy="DEPENDENCY")
            ex.rollback(batch_seq=2, strategy="DEPENDENCY")
            rb1 = ex.rollback(batch_seq=1, strategy="DEPENDENCY")
        self.assertEqual(rb1.blocked, [])
        self.assertIn("b1-up-auth", rb1.reverted)
        self.assertEqual(fabric.unhealthy_dcs(), [])


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.wd = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.wd, ignore_errors=True)

    def test_crash_then_recover_resumes_with_no_outage_or_dup(self):
        result = run_crash(self.wd)
        self.assertEqual(result.outcome, "recovered")
        self.assertEqual(result.metrics["outage_ticks"], 0)
        self.assertEqual(result.metrics["dup_mutations"], 0)
        self.assertGreaterEqual(result.metrics["dedup_replays"], 1)
        self.assertIn("b2-pin-dc-a-auth", result.recovery["replayed"])

    def test_stale_late_receipt_is_rejected(self):
        result = run_stale_receipt(self.wd)
        self.assertEqual(result.outcome, "recovered")
        self.assertEqual(result.metrics["stale_receipts"], 1)
        self.assertEqual(result.metrics["outage_ticks"], 0)
        # 陈旧回执不确认当前应用态，崩溃 cid 仍被幂等重放
        self.assertIn("b2-pin-dc-a-auth", result.recovery["replayed"])

    def test_recovered_fabric_matches_a_fresh_rollout(self):
        run_crash(self.wd)
        plan = build_canonical_plan()
        fabric, _ = new_fabric(self.wd)
        fresh_wd = tempfile.mkdtemp()
        try:
            fresh_fabric, _ = new_fabric(fresh_wd)
            with Journal(os.path.join(fresh_wd, "j.jsonl")) as j:
                Executor(fresh_wd, plan, fresh_fabric, j).execute_plan()
            self.assertEqual(fabric.snapshot()["active"],
                             fresh_fabric.snapshot()["active"])
            self.assertEqual(fabric.snapshot()["pins"],
                             fresh_fabric.snapshot()["pins"])
            self.assertEqual(fabric.snapshot()["local"],
                             fresh_fabric.snapshot()["local"])
        finally:
            shutil.rmtree(fresh_wd, ignore_errors=True)


class ConcurrencyTests(unittest.TestCase):
    def setUp(self):
        self.wd = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.wd, ignore_errors=True)

    def test_flock_serializes_concurrent_rollback(self):
        result = run_concurrent(self.wd, "DEPENDENCY", use_lock=True)
        self.assertEqual(result.outcome, "serialized")
        self.assertEqual(result.metrics["winners"], 1)
        self.assertEqual(result.metrics["lock_rejects"], 1)
        self.assertEqual(result.metrics["rb_records"], 1)
        self.assertEqual(result.metrics["dup_mutations"], 0)

    def test_lock_rejects_second_executor_directly(self):
        path = os.path.join(self.wd, "x.lock")
        with FileLock(path):
            with self.assertRaises(LockAcquireError):
                FileLock(path).acquire()

    def test_nolock_idempotent_stale_views_dedup_second_executor(self):
        # 两个执行器持同一发布后快照，对同一共享织物先后提交同一批回滚
        result = run_concurrent(self.wd, "DEPENDENCY", use_lock=False)
        self.assertEqual(result.outcome, "raced-stale-views")
        self.assertEqual(result.metrics["winners"], 2)
        self.assertEqual(result.metrics["rb_records"], 2)
        # 4 个逆变更重叠，但幂等键让第二个执行器全部命中幂等表
        self.assertEqual(result.metrics["overlap_changes"], 4)
        self.assertEqual(result.metrics["dedup_replays"], 4)
        self.assertEqual(result.metrics["dup_mutations"], 0)

    def test_nolock_nonidempotent_stale_views_duplicate_mutations(self):
        # 无锁 + 无幂等键：第二个执行器的同一批逆变更被真实再执行一遍
        result = run_concurrent(
            self.wd, "REVERSE", use_lock=False, idempotent=False)
        self.assertEqual(result.outcome, "raced-stale-views")
        self.assertEqual(result.metrics["overlap_changes"], 4)
        self.assertEqual(result.metrics["dup_mutations"], 4)
        self.assertEqual(result.metrics["dedup_replays"], 0)
        self.assertEqual(result.metrics["rb_records"], 2)


if __name__ == "__main__":
    unittest.main()
