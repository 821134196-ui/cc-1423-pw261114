"""变更计划：批次结构与标准实验拓扑。"""

from __future__ import annotations

import dataclasses

from .model import Change, ChangeType


@dataclasses.dataclass(frozen=True)
class Batch:
    seq: int
    name: str
    changes: tuple[Change, ...]


@dataclasses.dataclass(frozen=True)
class Plan:
    batches: tuple[Batch, ...]

    @property
    def all_changes(self) -> tuple[Change, ...]:
        return tuple(c for b in self.batches for c in b.changes)


# ---- 标准拓扑 -------------------------------------------------------------
# 共享服务：auth、quota；机房：dc-a .. dc-d
# 初始状态：两个共享服务只提供 v1，四个机房均 pin v1、本地配置 cfg-v1
SERVICES = ("auth", "quota")
DCS = ("dc-a", "dc-b", "dc-c", "dc-d")
INITIAL_VERSION = "v1"
TARGET_VERSION = "v2"


def build_canonical_plan() -> Plan:
    """三批次计划：

    B1 基础层：共享服务发布 v2（保留 v1）+ 四个机房本地配置升级（无共享依赖）
    B2 第一批机房：dc-a、dc-b 把 auth/quota pin 到 v2
    B3 第二批机房：dc-c、dc-d 把 auth/quota pin 到 v2
    """
    b1: list[Change] = []
    for svc in SERVICES:
        b1.append(
            Change(
                cid=f"b1-up-{svc}",
                ctype=ChangeType.SHARED_UP,
                target=svc,
                value=TARGET_VERSION,
                batch=1,
                deps=(),
                note=f"{svc} 发布 {TARGET_VERSION}",
            )
        )
    for dc in DCS:
        b1.append(
            Change(
                cid=f"b1-local-{dc}",
                ctype=ChangeType.DC_LOCAL,
                target=dc,
                value="cfg-v2",
                batch=1,
                old_value="cfg-v1",
                note=f"{dc} 本地配置升级",
            )
        )

    def pin_batch(seq: int, name: str, dcs: tuple[str, ...]) -> Batch:
        changes: list[Change] = []
        for dc in dcs:
            for svc in SERVICES:
                changes.append(
                    Change(
                        cid=f"b{seq}-pin-{dc}-{svc}",
                        ctype=ChangeType.DC_PIN,
                        target=dc,
                        service=svc,
                        value=TARGET_VERSION,
                        batch=seq,
                        deps=(f"{svc}@{TARGET_VERSION}",),
                        old_value=INITIAL_VERSION,
                        note=f"{dc} pin {svc} {TARGET_VERSION}",
                    )
                )
        return Batch(seq=seq, name=name, changes=tuple(changes))

    return Plan(
        batches=(
            Batch(seq=1, name="基础层:共享服务v2+本地配置", changes=tuple(b1)),
            pin_batch(2, "第一批机房:dc-a,dc-b", DCS[:2]),
            pin_batch(3, "第二批机房:dc-c,dc-d", DCS[2:]),
        )
    )
