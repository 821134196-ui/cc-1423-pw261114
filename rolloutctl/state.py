"""从只追加日志重建执行器状态。

重建规则（按 seq 顺序折叠）：
- intent:  记录某 cid 最新一次执行 incarnation 与乐观修订号
- applied: 维护 base cid 的逻辑方向：应用原变更 -> +1，应用其 #rb 逆变更 -> -1
- receipt: 按记录中的 stale 标记区分有效回执与陈旧回执
- rollback: 汇总被安全检查阻塞的变更及策略结果
"""

from __future__ import annotations

import dataclasses

from .model import Change


def base_cid(cid: str) -> str:
    return cid[:-3] if cid.endswith("#rb") else cid


@dataclasses.dataclass
class RebuiltState:
    revision: int = 0
    intent_inc: dict[str, int] = dataclasses.field(default_factory=dict)
    # base cid -> +1 当前为应用态, -1 当前为回滚态
    direction: dict[str, int] = dataclasses.field(default_factory=dict)
    applied_tick: dict[str, int] = dataclasses.field(default_factory=dict)
    acked: set[str] = dataclasses.field(default_factory=set)
    # 只含当前 incarnation 的有效回执；陈旧回执不算确认
    valid_acked: set[str] = dataclasses.field(default_factory=set)
    stale_receipts: list[dict] = dataclasses.field(default_factory=list)
    blocked: list[dict] = dataclasses.field(default_factory=list)
    last_seq: int = 0

    def is_active(self, cid: str) -> bool:
        return self.direction.get(base_cid(cid), 0) > 0

    def is_rolled_back(self, cid: str) -> bool:
        return self.direction.get(base_cid(cid), 0) < 0


def rebuild(records: list[dict], plan_changes: tuple[Change, ...]) -> RebuiltState:
    st = RebuiltState()
    for rec in records:
        st.last_seq = rec["seq"]
        kind = rec["kind"]
        if kind == "intent":
            st.revision = max(st.revision, rec.get("revision", 0))
            st.intent_inc[rec["cid"]] = rec["inc"]
        elif kind == "applied":
            cid = rec["cid"]
            st.applied_tick[cid] = rec["tick"]
            if cid.endswith("#rb"):
                st.direction[base_cid(cid)] = -1
            else:
                st.direction[cid] = 1
        elif kind == "receipt":
            if rec.get("stale"):
                st.stale_receipts.append(rec)
            else:
                st.acked.add(rec["cid"])
                st.valid_acked.add(rec["cid"])
        elif kind == "rollback":
            st.revision = max(st.revision, rec.get("revision", 0))
            st.blocked.extend(rec.get("blocked", []))
        # marker 无需折叠
    return st
