"""Read-only HUD accounting independent of Qt and of any cloud credentials."""

import json
import re
from datetime import datetime

_TS = re.compile(r"^\[(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)\]")
_READ = re.compile(r"\bread=(\d+)")
_USEFUL = re.compile(r"\buseful=(\d+)")
_WORKERS = re.compile(r"workers=(\d+/\d+)")
_TOP = re.compile(r"FLOW \S+ ([0-9a-f]+) .*?top=([\d.]+)%")


def compute_task_metrics(task, debt_cap):
    pp = int(task.get("pulled_bytes") or 0)
    bd = int(task.get("baidu_pulled_bytes") or 0)
    uncertain = int(task.get("uncertain_bytes") or 0)
    total = pp + bd + uncertain
    flows = (task.get("flows") or {}).values()
    # Old snapshots only have per-receiver injection counters.
    if "pikpak_useful_bytes" in task or "baidu_useful_bytes" in task:
        useful = sum(int(task.get(f"{source}_useful_bytes") or 0) for source in ("pikpak", "baidu"))
    else:
        useful = sum(int(f.get("injected") or 0) for f in flows)
    uploaded = sum(
        int(v.get("uploaded") or 0)
        for v in (task.get("volunteers") or {}).values()
        if not v.get("cheater")
    )
    return dict(
        pp_bytes=pp,
        bd_bytes=bd,
        unc_bytes=uncertain,
        total_pulled=total,
        useful_bytes=useful,
        redundant_bytes=max(0, total - useful),
        useful_ratio=min(1.0, useful / total) if total else 0.0,
        vols_up=uploaded,
        leverage=uploaded / total if total else 0.0,
        debt=sum(int(f.get("debt") or 0) for f in flows),
        debt_cap=max(1, debt_cap),
        needed=sum(int(f.get("needed") or 0) for f in flows),
        books=len(task.get("books") or {}),
    )


def aggregate(tasks):
    total = sum(t["total_pulled"] for t in tasks)
    useful = sum(min(t["total_pulled"], t["useful_bytes"]) for t in tasks)
    uploaded = sum(t["vols_up"] for t in tasks)
    return dict(
        active_useful_ratio=useful / total if total else 0.0,
        active_redundant_gb=(total - useful) / 1e9,
        avg_leverage=uploaded / total if total else 0.0,
    )


def log_rates(lines, now):
    """Never count both BD-PULL and the same bytes in BD-ROLL."""
    pp15 = pp30 = bd180 = useful15 = useful30 = useful180 = 0
    workers, tops, newest = "-/-", {}, float("inf")
    for line in lines:
        match = _TS.match(line)
        if not match:
            continue
        try:
            age = now - datetime.fromisoformat(match[1]).timestamp()
        except (OSError, ValueError, OverflowError):
            continue
        if not 0 <= age <= 180:
            continue
        newest = min(newest, age)
        if " SLOT " in line and (match := _WORKERS.search(line)):
            workers = match[1]
        elif " FLOW " in line and (match := _TOP.search(line)):
            tops[match[1]] = float(match[2])
        elif " BD-PULL " in line and (match := _READ.search(line)):
            bd180 += int(match[1])
        elif " BD-ROLL " in line and (match := _USEFUL.search(line)):
            useful180 += int(match[1])
        elif " ROLL " in line and age <= 30:
            # Attempts that failed still used bandwidth; never infer useful bytes from read=.
            pulled = int(match[1]) if (match := _READ.search(line)) else 0
            useful = int(match[1]) if (match := _USEFUL.search(line)) else 0
            pp30 += pulled
            useful30 += useful
            if age <= 15:
                pp15 += pulled
                useful15 += useful
    return dict(
        alive=newest < 45,
        workers=workers,
        latest_top=tops,
        prod_bps=max(pp15 / 15, pp30 / 30),
        bd_bps=bd180 / 180,
        useful_bps=max(useful15 / 15, useful30 / 30) + useful180 / 180,
    )


def historical_hits(path):
    """Optional historical counts only. Do not retain account or file identifiers."""
    hits = misses = hit_bytes = 0
    try:
        with path.open(encoding="utf-8", errors="replace") as stream:
            for line in stream:
                try:
                    row = json.loads(line)
                    if not isinstance(row, dict):
                        continue
                    if row.get("status") == "HIT":
                        hit_bytes += max(0, int(row.get("size") or 0))
                        hits += 1
                    elif row.get("status") == "MISS":
                        misses += 1
                except (TypeError, ValueError, OverflowError):
                    continue
    except OSError:
        pass
    return dict(hits=hits, misses=misses, hit_bytes=hit_bytes)
