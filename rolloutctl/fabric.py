"""机房织物模拟。

织物本身也是持久化的（fabric.json 每次变更原子落盘），这样"执行器中途退出
后由新执行器接管"才是真实的恢复路径：新执行器同时重放日志与织物快照。

关键机制：
- apply 按 cid 幂等：同 cid 重放只产生幂等命中（dedup_replay），不重复变更；
  idempotent=False 时模拟没有幂等键的旧织物，会重复计数（dup_mutation）。
- 回执进入持久化 outbox，执行器在后续 tick 才能取到，从而可注入"晚回执"。
- crash_after 让织物在提交后、回执入箱前崩溃，模拟执行器消失。
- 健康判定：机房 pin 的每个服务版本必须仍在该共享服务的活跃版本集合中，
  且本地配置非空；不满足即失联，累计失联 tick。
"""

from __future__ import annotations

import dataclasses
import json
import os
import tempfile
from typing import Optional

from .model import Change, ChangeType, Receipt


@dataclasses.dataclass
class FabricState:
    tick: int = 0
    # 服务 -> 活跃能力版本集合（有序）
    active: dict[str, list[str]] = dataclasses.field(default_factory=dict)
    # 机房 -> 服务 -> 当前 pin 的版本
    pins: dict[str, dict[str, str]] = dataclasses.field(default_factory=dict)
    # 机房 -> 本地配置标签
    local: dict[str, str] = dataclasses.field(default_factory=dict)
    # 已提交过的 cid -> 提交 tick（幂等表）
    applied_cids: dict[str, int] = dataclasses.field(default_factory=dict)


class Fabric:
    def __init__(
        self,
        state_path: str,
        outbox_path: str,
        *,
        idempotent: bool = True,
        crash_after: Optional[str] = None,
        apply_latency: int = 1,
        receipt_delay: int = 2,
        tick_observer: Optional[Any] = None,
    ) -> None:
        self.state_path = state_path
        self.outbox_path = outbox_path
        self.config_path = os.path.join(os.path.dirname(state_path), "fabric.config.json")
        self.crash_after = crash_after  # 应用该 cid 后模拟崩溃
        self.apply_latency = apply_latency
        self.receipt_delay = receipt_delay
        self.tick_observer = tick_observer  # 每次时钟推进后回调，用于失联采样
        self.state = FabricState()
        self.outbox: list[dict] = []
        self.dup_mutations = 0
        self.dedup_replays = 0
        self.crashed = False
        self._load()
        # 幂等模式需要持久化，保证从工作目录副本重建的织物语义一致
        self._persist_config(idempotent)
        self.idempotent = self._load_config(idempotent)

    # ---- 持久化 ----------------------------------------------------------
    def _persist_config(self, idempotent: bool) -> None:
        if not os.path.exists(self.config_path):
            with open(self.config_path, "w", encoding="utf-8") as f:
                json.dump({"idempotent": idempotent}, f)

    def _load_config(self, default: bool) -> bool:
        if os.path.exists(self.config_path):
            with open(self.config_path, encoding="utf-8") as f:
                return bool(json.load(f)["idempotent"])
        return default

    def _load(self) -> None:
        if os.path.exists(self.state_path):
            with open(self.state_path, encoding="utf-8") as f:
                raw = json.load(f)
            self.state = FabricState(
                tick=raw["tick"],
                active={k: list(v) for k, v in raw["active"].items()},
                pins={k: dict(v) for k, v in raw["pins"].items()},
                local=dict(raw["local"]),
                applied_cids=dict(raw["applied_cids"]),
            )
            # 崩溃注入只对"首次提交"有效：恢复出来的织物已包含该 cid，
            # 清除注入，避免新执行器重放时二次崩溃
            if self.crash_after and self.crash_after in self.state.applied_cids:
                self.crash_after = None
        if os.path.exists(self.outbox_path):
            with open(self.outbox_path, encoding="utf-8") as f:
                self.outbox = [json.loads(line) for line in f if line.strip()]

    def _persist(self) -> None:
        for path, payload in (
            (self.state_path, dataclasses.asdict(self.state)),
        ):
            d = os.path.dirname(path) or "."
            fd, tmp = tempfile.mkstemp(dir=d)
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as f:
                    json.dump(payload, f, ensure_ascii=False)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp, path)
            finally:
                if os.path.exists(tmp):
                    os.unlink(tmp)
        with open(self.outbox_path, "w", encoding="utf-8") as f:
            for item in self.outbox:
                f.write(json.dumps(item, ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())

    # ---- 初始化拓扑 ------------------------------------------------------
    def seed(self, services: tuple[str, ...], dcs: tuple[str, ...], version: str,
             local_tag: str) -> None:
        for svc in services:
            self.state.active[svc] = [version]
        for dc in dcs:
            self.state.pins[dc] = {svc: version for svc in services}
            self.state.local[dc] = local_tag
        self._persist()

    # ---- 变更提交 --------------------------------------------------------
    def _bump_tick(self, n: int) -> None:
        self.state.tick += n
        if self.tick_observer is not None:
            self.tick_observer(self.state.tick)

    def apply(self, change: Change) -> Receipt:
        st = self.state
        self._bump_tick(self.apply_latency)
        already = change.cid in st.applied_cids

        if already:
            if self.idempotent:
                # 幂等命中：织物状态不动，重复请求同步返回原始提交 tick 的回执
                self.dedup_replays += 1
                receipt = Receipt(cid=change.cid, tick=st.applied_cids[change.cid])
                deliver_at = st.tick
            else:
                # 无幂等键的旧织物：重复执行一次，留下重复变更痕迹
                self.dup_mutations += 1
                self._mutate(change)
                receipt = Receipt(cid=change.cid, tick=st.tick)
                deliver_at = st.tick
        else:
            self._mutate(change)
            st.applied_cids[change.cid] = st.tick
            receipt = Receipt(cid=change.cid, tick=st.tick)
            deliver_at = st.tick + self.receipt_delay
            # 崩溃注入只在首次提交时触发；恢复重放走幂等分支，不会二次崩溃
            if self.crash_after == change.cid:
                self._persist()
                self.crashed = True
                raise ExecutorCrash(change.cid, st.tick)

        self.outbox.append(
            {"cid": change.cid, "tick": receipt.tick, "deliver_at": deliver_at}
        )
        self._persist()
        return receipt

    def _mutate(self, change: Change) -> None:
        st = self.state
        t = change.ctype
        if t is ChangeType.SHARED_UP:
            versions = st.active.setdefault(change.target, [])
            if change.value not in versions:
                versions.append(change.value)
        elif t is ChangeType.SHARED_DOWN:
            versions = st.active.get(change.target, [])
            if change.value in versions:
                versions.remove(change.value)
        elif t is ChangeType.DC_PIN:
            assert change.service is not None
            st.pins.setdefault(change.target, {})[change.service] = change.value
        elif t is ChangeType.DC_LOCAL:
            st.local[change.target] = change.value

    # ---- 回执与时钟 ------------------------------------------------------
    def advance(self, ticks: int = 1) -> None:
        self._bump_tick(ticks)

    def drain_receipts(self) -> list[Receipt]:
        """取走所有到期回执（outbox 是持久化的，重启后仍可领取）。"""
        ready = [r for r in self.outbox if r["deliver_at"] <= self.state.tick]
        self.outbox = [r for r in self.outbox if r["deliver_at"] > self.state.tick]
        if ready:
            self._persist()
        return [Receipt(cid=r["cid"], tick=r["tick"]) for r in ready]

    def pending_receipts(self) -> list[Receipt]:
        """查看尚未到期的回执（用于晚回执场景检查）。"""
        return [Receipt(cid=r["cid"], tick=r["tick"]) for r in self.outbox]

    # ---- 健康度 ----------------------------------------------------------
    def unhealthy_dcs(self) -> list[str]:
        bad: list[str] = []
        for dc, pins in self.state.pins.items():
            if not self.state.local.get(dc):
                bad.append(dc)
                continue
            for svc, ver in pins.items():
                if ver not in self.state.active.get(svc, []):
                    bad.append(dc)
                    break
        return bad

    def snapshot(self) -> dict:
        return {
            "tick": self.state.tick,
            "active": {k: list(v) for k, v in self.state.active.items()},
            "pins": {k: dict(v) for k, v in self.state.pins.items()},
            "local": dict(self.state.local),
        }


class ExecutorCrash(RuntimeError):
    """模拟执行器在织物提交后崩溃。"""

    def __init__(self, cid: str, tick: int) -> None:
        super().__init__(f"执行器在应用 {cid} 后崩溃 (tick={tick})")
        self.cid = cid
        self.tick = tick
