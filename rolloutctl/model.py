"""领域模型：变更单与回执。

一张变更单 Change 描述一次不可再分的织物变更，cid 是其幂等键。
回滚 = 对原变更取 inverse()，逆变更的 cid 由原 cid 确定性派生，
保证回滚中途崩溃后重放不会产生第二张变更单。
"""

from __future__ import annotations

import dataclasses
import enum
from typing import Optional


class ChangeType(str, enum.Enum):
    SHARED_UP = "shared_up"        # 共享服务发布能力版本
    SHARED_DOWN = "shared_down"    # 共享服务下线能力版本
    DC_PIN = "dc_pin"              # 机房把某共享服务 pin 到指定版本
    DC_LOCAL = "dc_local"          # 机房本地配置（不依赖共享服务）


@dataclasses.dataclass(frozen=True)
class Change:
    cid: str
    ctype: ChangeType
    target: str                              # 服务名（shared_*）或机房名（dc_*）
    value: str                               # 版本号或配置标签
    batch: int
    deps: tuple[str, ...] = ()               # 静态依赖，形如 "auth@v2"
    service: Optional[str] = None            # DC_PIN 时对应的共享服务
    old_value: Optional[str] = None          # 回滚所需的旧值
    note: str = ""

    def inverse(self) -> "Change":
        """生成语义相反的变更单，逆变更 cid 稳定派生。"""
        inv_cid = f"{self.cid}#rb"
        if self.ctype is ChangeType.SHARED_UP:
            return dataclasses.replace(
                self, cid=inv_cid, ctype=ChangeType.SHARED_DOWN, note=f"回滚:{self.cid}"
            )
        if self.ctype is ChangeType.SHARED_DOWN:
            return dataclasses.replace(
                self, cid=inv_cid, ctype=ChangeType.SHARED_UP, note=f"回滚:{self.cid}"
            )
        if self.ctype is ChangeType.DC_PIN:
            assert self.old_value is not None and self.service is not None
            old_deps = (f"{self.service}@{self.old_value}",)
            return dataclasses.replace(
                self,
                cid=inv_cid,
                value=self.old_value,
                deps=old_deps,
                note=f"回滚:{self.cid}",
            )
        # DC_LOCAL
        assert self.old_value is not None
        return dataclasses.replace(
            self, cid=inv_cid, value=self.old_value, note=f"回滚:{self.cid}"
        )

    def to_dict(self) -> dict:
        d = dataclasses.asdict(self)
        d["ctype"] = self.ctype.value
        return d

    @classmethod
    def from_dict(cls, d: dict) -> "Change":
        return cls(
            cid=d["cid"],
            ctype=ChangeType(d["ctype"]),
            target=d["target"],
            value=d["value"],
            batch=d["batch"],
            deps=tuple(d.get("deps") or ()),
            service=d.get("service"),
            old_value=d.get("old_value"),
            note=d.get("note", ""),
        )


@dataclasses.dataclass(frozen=True)
class Receipt:
    """机房/服务返回的回执。tick 为变更被织物提交的逻辑时钟。"""

    cid: str
    tick: int

    def to_dict(self) -> dict:
        return dataclasses.asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "Receipt":
        return cls(cid=d["cid"], tick=d["tick"])
