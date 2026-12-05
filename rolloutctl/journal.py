"""只追加 JSONL 日志与跨执行器文件锁。

日志记录（rec）类型：
  intent   执行器声明准备应用某变更（含 incarnation、修订号）
  applied  织物已提交变更
  receipt  回执落账（迟到/陈旧回执也记录，带 stale 标记）
  rollback 回滚波次提交（含策略、修订号、结果）
  marker   批次边界等杂项

每条记录带单调递增的 seq 与逻辑时钟 tick，状态重建完全依赖该日志。
"""

from __future__ import annotations

import json
import os
from typing import Any, Optional


class Journal:
    def __init__(self, path: str) -> None:
        self.path = path
        self._fh: Optional[Any] = None
        self._read_only = False
        self.records: list[dict] = []
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        self.records.append(json.loads(line))

    def open(self) -> "Journal":
        if self._read_only:
            raise RuntimeError("只读 Journal 不可打开写句柄")
        self._fh = open(self.path, "a", encoding="utf-8")
        return self

    def close(self) -> None:
        if self._fh is not None:
            self._fh.close()
            self._fh = None

    def __enter__(self) -> "Journal":
        if self._fh is None and not self._read_only:
            self.open()
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    @property
    def next_seq(self) -> int:
        return (self.records[-1]["seq"] + 1) if self.records else 1

    def append(self, kind: str, **payload: Any) -> dict:
        assert self._fh is not None, "journal 未打开"
        rec = {"seq": self.next_seq, "kind": kind, **payload}
        self._fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
        self._fh.flush()
        os.fsync(self._fh.fileno())
        self.records.append(rec)
        return rec

    def since(self, seq: int) -> list[dict]:
        return [r for r in self.records if r["seq"] > seq]

    @classmethod
    def read_only(cls, path: str) -> "Journal":
        """只读加载，不持有写句柄（用于状态重建与报告核验）。"""
        j = cls.__new__(cls)
        j.path = path
        j._fh = None
        j._read_only = True
        j.records = []
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        j.records.append(json.loads(line))
        return j


class LockAcquireError(Exception):
    """文件锁获取失败（另一个执行器仍在运行）。"""


class FileLock:
    """flock 互斥锁；非阻塞，拿不到立即失败。"""

    def __init__(self, path: str) -> None:
        self.path = path
        self._fh: Optional[Any] = None

    def acquire(self) -> None:
        import fcntl

        self._fh = open(self.path, "a", encoding="utf-8")
        try:
            fcntl.flock(self._fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as e:
            self._fh.close()
            self._fh = None
            raise LockAcquireError(f"锁被占用: {self.path}") from e

    def release(self) -> None:
        import fcntl

        if self._fh is not None:
            fcntl.flock(self._fh.fileno(), fcntl.LOCK_UN)
            self._fh.close()
            self._fh = None

    def __enter__(self) -> "FileLock":
        self.acquire()
        return self

    def __exit__(self, *exc: Any) -> None:
        self.release()
