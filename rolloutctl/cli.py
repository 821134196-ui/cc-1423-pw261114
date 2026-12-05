"""命令行入口：运行对比场景并输出表格与 JSON 报告。

用法:
    python3 -m rolloutctl.cli                 # 跑完整对比，输出到 runs/
    python3 -m rolloutctl.cli --out DIR       # 指定输出目录
"""

from __future__ import annotations

import argparse
import json
import os

from .scenarios import ScenarioResult, run_suite


def _row(r: ScenarioResult) -> list[str]:
    m = r.metrics
    return [
        r.scenario,
        r.strategy,
        "加锁" if r.locked else "无锁",
        "幂等" if r.idempotent else "无幂等键",
        r.outcome,
        str(m.get("outage_ticks", 0)),
        str(m.get("dup_mutations", 0)),
        str(m.get("dedup_replays", 0)),
        str(len(r.rollback["blocked"]) if r.rollback else m.get("stale_receipts", 0)),
        str(m.get("final_tick", 0)),
    ]


def format_table(results: list[ScenarioResult]) -> str:
    headers = ["场景", "回滚策略", "并发", "织物", "结果",
               "失联tick", "重复变更", "幂等重放", "阻塞/陈旧数", "终态时钟"]
    rows = [_row(r) for r in results]
    widths = [
        max(len(h), *(len(row[i]) for row in rows)) for i, h in enumerate(headers)
    ]
    line = "  ".join(h.ljust(widths[i]) for i, h in enumerate(headers))
    sep = "=" * len(line)
    out = [sep, line, "-" * len(line)]
    for row in rows:
        out.append("  ".join(v.ljust(widths[i]) for i, v in enumerate(row)))
    out.append(sep)
    return "\n".join(out)


def explain(results: list[ScenarioResult]) -> str:
    lines: list[str] = []
    for r in results:
        m = r.metrics
        head = f"## {r.scenario} / {r.strategy} / {r.outcome}"
        lines.append(head)
        if r.rollback:
            if r.rollback["blocked"]:
                for b in r.rollback["blocked"]:
                    lines.append(f"  - 阻塞 {b['cid']}: {b['reason']}")
            lines.append(f"  - 已撤销 {len(r.rollback['reverted'])} 项")
        if r.recovery:
            lines.append(
                f"  - 恢复重放 {r.recovery['replayed']}，"
                f"陈旧回执 {r.recovery['stale_receipts']} 张"
            )
        lines.append(
            f"  - 失联 {m.get('outage_ticks', 0)} tick "
            f"({m.get('outage_per_dc', {})})，"
            f"重复变更 {m.get('dup_mutations', 0)}，"
            f"幂等重放 {m.get('dedup_replays', 0)}"
        )
        if "winners" in m:
            lines.append(
                f"  - 并发: 成功者 {m['winners']}，锁拒绝 {m['lock_rejects']}，"
                f"回滚记录 {m['rb_records']} 条"
            )
    return "\n".join(lines)


def main() -> None:
    ap = argparse.ArgumentParser(description="分机房配置变更与回滚对比工具")
    ap.add_argument("--out", default="runs", help="工作目录与报告输出目录")
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)

    results = run_suite(args.out)
    print(format_table(results))
    print()
    print(explain(results))

    report = [
        {
            "scenario": r.scenario,
            "strategy": r.strategy,
            "locked": r.locked,
            "idempotent": r.idempotent,
            "outcome": r.outcome,
            "metrics": r.metrics,
            "rollback": r.rollback,
            "recovery": r.recovery,
            "events_tail": r.events_tail,
        }
        for r in results
    ]
    report_path = os.path.join(args.out, "report.json")
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print(f"\nJSON 报告: {report_path}")


if __name__ == "__main__":
    main()
