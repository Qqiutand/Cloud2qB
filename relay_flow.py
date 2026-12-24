"""Fast Rarest-Piece Producer -> Consumer streaming feedback policy."""

from statistics import median

import relay_policy as policy
from relay_policy import MIB

MODE = "热补片 · 增量反馈"
INTERVAL = 5
WINDOW = 60
MAX_GAP = 35
HORIZON = 300  # only defer to pure BT if external seeds alone will finish within 5 min
PILOT = 64 * MIB
BOOST = 96 * MIB
MAX_UNRETURNED = 512 * MIB
NO_UPTAKE_DEBT_FLOOR = 256 * MIB
SLOW_SECONDS = 120
MAX_REQUESTS = 16
PREFETCH = 20  # keep up to 36 pieces queued so 16 CDN workers never starve
NO_UPTAKE_RETRY = 30
GRANT_TTL = 240


def slope(series, field):
    """Linear regression over actual timestamps, not polls. Never extrapolate across a counter reset."""
    if len(series) < 2:
        return 0.0
    x = [v[0] - series[0][0] for v in series]
    avg = sum(x) / len(x)
    denom = sum((t - avg) ** 2 for t in x)
    if not denom:
        return 0.0
    return max(
        0.0,
        sum((t - avg) * (v[field] - series[0][field]) for t, v in zip(x, series))
        / denom,
    )


def supply_count(t, peer):
    """Only BitTorrent's unchoked-interested state (U) or live payload upload
    proves we are actively offering data the peer wants.
    """
    n = t.get("pieces_num", 0)
    have = t.get("pieces_have", 0)
    if not 0 < have <= n or t.get("state") not in (
        "downloading",
        "stalledDL",
        "forcedDL",
        "uploading",
        "stalledUP",
        "forcedUP",
    ):
        return 0
    flags = set(str(peer.get("flags", "")).split())
    return 1 if peer.get("up_speed", 0) > 0 or "U" in flags else 0


def update_peer(rec, now, progress, uploaded, ready, total):
    series = rec.setdefault("points", [])
    if series and (
        not 0 < now - series[-1][0] <= MAX_GAP
        or progress < series[-1][1]
        or uploaded < series[-1][2]
    ):
        series.clear()
        rec.pop("slow_since", None)
    # Track external-only progress (total progress minus our own cumulative upload fraction)
    # so our own hot-fed pieces never trick the scheduler into thinking external BT is fast!
    our_frac = (uploaded / total) if total > 0 else 0.0
    ext_prog = progress - our_frac
    series.append([now, progress, uploaded, bool(ready), ext_prog])
    while series and now - series[0][0] > WINDOW:
        series.pop(0)
    start = len(series)
    while start and series[start - 1][3]:
        start -= 1
    usable = series[start:]
    seconds = now - usable[0][0] if usable else 0
    rate = (uploaded - usable[0][2]) / seconds if seconds else 0
    gap = (1 - progress) * total
    if ready and rate < 16 * 1024 and gap > rate * HORIZON:
        rec.setdefault("slow_since", now)
    else:
        rec.pop("slow_since", None)
    slow = now - rec.get("slow_since", now)
    if slow >= 90:
        kind = "slow"
    elif seconds >= 15 and (rate >= 256 * 1024 or rate * HORIZON >= gap):
        kind = "active"
    else:
        kind = "sample" if ready else "unsupplied"
    vel = slope(series, 1)
    ext_vel = slope(series, 4)
    rec.update(
        progress=progress,
        velocity=vel,
        ext_velocity=ext_vel,
        span=now - series[0][0],
        eat_bps=rate,
        eligible_seconds=seconds,
        slow_seconds=slow,
        kind=kind,
    )


def buyers(a, samples, torrents, now):
    """IP totals are already de-duplicated by policy.observe, including multi-host runs."""
    live = {}
    for m, peers in samples.items():
        for p in peers.values():
            ip = policy.peer_ip(p)
            if (
                not policy.legitimate(p)
                or not 0.01 <= p["progress"] < 1
                or ip not in a["volunteers"]
                or a["volunteers"][ip].get("cheater")
            ):
                continue
            progress, ready = live.get(ip, (0, False))
            live[ip] = (
                max(progress, p["progress"]),
                ready or bool(supply_count(torrents[m], p)),
            )
    prev = a.get("buyers", {})
    a["buyers"] = {ip: prev.get(ip, {}) for ip in live}
    for ip, (progress, ready) in live.items():
        rec = a["buyers"][ip]
        update_peer(
            rec,
            now,
            progress,
            a["volunteers"][ip]["uploaded"],
            ready,
            a["torrent_size_bytes"],
        )
        a["volunteers"][ip].update(
            eat_bps=rec["eat_bps"],
            supply_seconds=rec["eligible_seconds"],
            buyer=rec["kind"],
        )
    a["all_slow"] = False  # deprecated: never trip false 2-minute slow fuses


def ceiling(buyers, ips, n):
    """Identify the leading waiter cluster immediately (no 30s artificial delay)
    and measure external-only BT ETA so slow or near-finish leaders get fed right away.
    """
    all_live = {ip: buyers[ip] for ip in ips if ip in buyers}
    if not all_live:
        return [], None, None
    gap = min(1 - v["progress"] for v in all_live.values())
    top = [ip for ip, v in all_live.items() if 1 - v["progress"] <= gap * 1.15 + max(1 / max(1, n), 0.02)]
    if not top:
        top = list(all_live)
    mature = [ip for ip in top if all_live[ip].get("span", 0) >= 10]
    if not mature:
        # Start supplying immediately on first sighting instead of waiting 30s!
        return top, 0.0, None
    rate = median(all_live[ip].get("ext_velocity", all_live[ip].get("velocity", 0.0)) for ip in mature)
    remaining = median(1 - all_live[ip]["progress"] for ip in mature)
    top_prog = max(all_live[ip]["progress"] for ip in top)
    # High-progress waiters (>=85%) should sprint straight to 100% via PikPak without pausing for slow BT.
    eta = None if top_prog >= 0.85 else (remaining / rate if rate > 1e-12 else None)
    return top, rate, eta


def observe_swarm(history, now, peers, seeds, availability):
    """Rank rarest missing piece regions immediately from pieceAvailability.

    Universal gaps (avail <= max(seeds, min_avail)) come first, followed by
    rarest-first tiers (avail < seeds + num_waiters) where connected waiters still lack pieces.
    """
    live = {
        policy.peer_ip(p): p["progress"]
        for p in peers
        if policy.legitimate(p) and 0.01 <= p["progress"] < 1
    }
    n = len(availability)
    if not n or not live or seeds < 0 or (seeds > 0 and max(availability) == 0):
        history.clear()
        return None
    floor = min(availability)
    base_tier = max(0, min(seeds, floor)) if seeds > 0 else floor
    holes = [i for i, v in enumerate(availability) if v <= max(seeds, floor)]
    if history and (
        history[-1]["n"] != n or not 0 <= now - history[-1]["ts"] <= MAX_GAP
    ):
        history.clear()
    if not history or now > history[-1]["ts"]:
        history.append(dict(ts=now, n=n, live=live, seeds=seeds, holes=holes, floor=floor))
    del history[:-3]
    common = set.intersection(*(set(x["holes"]) for x in history)) if len(history) >= 2 else set(holes)
    # Focus rarest-piece tiers on the leading waiter cluster so a 4% newcomer
    # never causes PikPak to download pieces that 99% domestic leaders + seeds already hold!
    top_prog = max(live.values())
    min_gap = 1.0 - top_prog
    top_waiters = [
        prog
        for prog in live.values()
        if (1.0 - prog) <= min_gap * 1.15 + max(1 / max(1, n), 0.02)
    ]
    leader_max_gap = max(1, round(max(1.0 - prog for prog in top_waiters) * n) + 2)
    leader_full_count = max(seeds, floor) + max(1, len(top_waiters))
    rarest_candidates = [
        (availability[i], i)
        for i in range(n)
        if availability[i] < leader_full_count
    ]
    rarest_candidates.sort()
    rarest_candidates = rarest_candidates[:leader_max_gap]
    # Put universal common gaps strictly first (in piece order for CDN file locality), then next-rarest tiers
    ordered = sorted(common)[:leader_max_gap]
    seen = set(ordered)
    for _, idx in rarest_candidates:
        if idx not in seen:
            ordered.append(idx)
            seen.add(idx)
    zero = {i for i, v in enumerate(availability) if v == 0}
    complete = all(x["seeds"] > 0 or x["floor"] > 0 for x in history)
    return dict(
        common=common or set(ordered),
        ordered=ordered,
        missing=len(zero),
        coverage=True if (len(history) >= 2 and complete) else (False if zero else None),
        live=live,
        base_tier=base_tier,
    )


def report_delivery(flow, now, paid, confirmed, targets, records):
    """One baseline per purchase. Never count traffic before qB accepted a piece."""
    flow["debt"] = flow.get("debt", 0) + paid
    flow["last_cost"] = paid
    flow["last_injected"] = confirmed
    flow["injected"] = flow.get("injected", 0) + confirmed
    flow["feedback_ts"] = now
    flow["eta"] = 0.0
    flow["response_bytes"] = 0
    flow["baseline"] = (
        {ip: records[ip]["uploaded"] for ip in targets if ip in records}
        if confirmed
        else {}
    )
    flow["baseline_ts"] = now
    if not confirmed:
        flow["retry_after"] = now + 15


def feedback(flow, records, now):
    """Operational proxy tracking how quickly buffered pieces are consumed by peers."""
    start = flow.get("feedback_ts")
    if start is None or now < start:
        return
    if now - start > WINDOW:
        flow["baseline"] = {}
        return
    received = sum(
        max(0, records[ip]["uploaded"] - base)
        for ip, base in flow.get("baseline", {}).items()
        for _ in (0,)
        if ip in records
    )
    received = max(received, flow.get("response_bytes", 0))
    delta = max(0, received - flow.get("response_bytes", 0))
    flow["debt"] = max(0, flow.get("debt", 0) - delta)
    flow["response_bytes"] = received
    flow["eta"] = received / max(1, flow.get("last_cost", 0))


def decision(flow, leaders, eta_seconds, now, piece_size):
    if not leaders:
        return 0, "sampling"
    if eta_seconds is not None and eta_seconds <= HORIZON:
        return 0, "BT progressing"
    if now < flow.get("retry_after", 0):
        return 0, "network backoff"
    debt = flow.get("debt", 0)
    if debt >= MAX_UNRETURNED:
        return 0, "buffer full; waiting consumer upload"
    if (
        debt >= NO_UPTAKE_DEBT_FLOOR
        and flow.get("last_injected", 0)
        and flow.get("eta", 0) < 0.05
    ):
        anchor = flow.get("last_offer") or flow.get("feedback_ts", 0)
        if now - anchor < NO_UPTAKE_RETRY:
            return 0, "waiting peer uptake"
    target = BOOST if flow.get("eta", 0) >= 0.5 else PILOT
    want = max(min(MAX_REQUESTS, 8), target // max(1, piece_size))
    room_pieces = max(1, (MAX_UNRETURNED - debt) // max(1, piece_size))
    return min(want, room_pieces), "supply"


STALL_EXIT_SECONDS = 1800
NO_CN_EXIT_SECONDS = 600


def verdict(a, now):
    """Rule-based graduation and timeouts, independent of optional AI review."""
    if a.get("stable", 0) >= 2 or a.get("graduated_ready", 0) >= 2:
        return "毕业"
    if a.get("graduated_count", 0) >= 2 or a.get("online", 0) >= 2:
        return None
    if a.get("empty_since") is not None and now - a["empty_since"] >= 600:
        return "放弃·没人等"
    started = a.get("started_ts")
    last_prog = a.get("last_progress_ts")
    if (
        started is not None
        and last_prog is not None
        and now - started >= STALL_EXIT_SECONDS
        and now - last_prog >= STALL_EXIT_SECONDS
        and not a.get("hot_orders")
    ):
        return "放弃·30分钟无进展"
    return None
