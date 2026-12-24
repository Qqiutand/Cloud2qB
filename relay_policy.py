"""Cloud2qB policy. No network, filesystem writes or qBittorrent mutations."""

from __future__ import annotations

import ipaddress
import re

GIB = 1024**3
MIB = 1024**2
MAX_PROBES = 4
MAX_DOWNLOADS = 3
REMOTE_MAX_DOWNLOADS = 5
HOME_RESERVE = 50 * GIB
LOCAL_LIMIT = 256 * GIB
COOLDOWN = 6 * 3600
PROBE_SECONDS = 120  # minimum after verified metadata, never a timeout
PROBE_IDLE = 3 * 60
PROBE_SEEN = 10 * 60
PROBE_EDU = 15 * 60
EDU = ("2001:da8:", "2001:250:")
BLOCKED = (
    "_minus_",
    "libgen_li_non_fic",
    "hathitrust",
    "academia_edu",
    "upload_files_duxiu_main__",
    "(1)",
    "保存中",
)
CN_V6 = ("2408:", "2409:", "240e:", "240c:", "2001:da8:", "2001:250:")
# Prefix heuristics, not a GeoIP database; never sufficient for a ban.
FAKE_CN_V4 = ("142.86.", "142.171.", "142.4.", "107.148.", "107.172.",
              "192.210.", "198.46.", "23.94.", "23.95.")
PCDN = (
    "gopeed",
    "bt-scoring",
    "anacrolix",
    "xunlei",
    "thunder",
    "qqdownload",
    "xfplay",
    "baiduyun",
    "flashget",
    "tuotu",
    "taipei-torrent",
    "metaseeder",
    "ip 0.0.0.1",
    "pcdn",
)


def forbidden(row):
    text = " ".join(str(row.get(k, "")) for k in ("name", "source", "remote_dir")).lower()
    return (
        any(x in text for x in BLOCKED)
        or row.get("is_metadata", False)
        or int(row.get("num_files") or row.get("file_count") or 0) > 7000
    )


def valid_hash(h):
    return bool(re.fullmatch("[a-f0-9]{40}", h))


def peer_ip(peer):
    try:
        ip = ipaddress.ip_address(str(peer.get("ip", "")).strip("[]"))
    except ValueError:
        return ""
    ip = getattr(ip, "ipv4_mapped", None) or ip
    return "" if ip.is_loopback or ip.is_unspecified else str(ip)


def domestic(peer):
    ip = peer_ip(peer)
    if ":" in ip:
        return ip.startswith(CN_V6)
    return bool(ip) and not ip.startswith(FAKE_CN_V4) and str(peer.get("country_code", "")).upper() == "CN"


def legitimate(peer):
    client = str(peer.get("client") or "").lower()
    return (
        bool(peer_ip(peer))
        and not any(x in client for x in PCDN)
        and (bool(client) or float(peer.get("progress", 0)) > 0)
    )


def waiting(peer):
    return legitimate(peer) and 0.01 <= float(peer["progress"]) <= 0.999


def snapshot(peers, seed_count=0):
    # One person per IP even when two ports/hosts see the same peer.
    by_ip = {}
    for p in peers:
        ip = peer_ip(p)
        if legitimate(p) and (ip not in by_ip or p["progress"] > by_ip[ip]["progress"]):
            by_ip[ip] = p
    dl = [p for p in by_ip.values() if waiting(p)]
    progress = sorted((float(p["progress"]) for p in dl), reverse=True)
    v6 = sum(":" in peer_ip(p) for p in dl)
    cn = sum(domestic(p) for p in dl)
    cn6 = sum(peer_ip(p).startswith(CN_V6) for p in dl)
    seeds = max(seed_count, sum(p["progress"] == 1 for p in by_ip.values()))
    return dict(
        real=len(dl),
        ipv6=v6,
        cn=cn,
        cn6=cn6,
        edu6=sum(peer_ip(p).startswith(EDU) for p in dl),
        progress=progress,
        seeds=seeds,
        fast=len(dl) >= 2 and progress[1] >= 0.70,
        priority=len(dl) >= 2 and progress[1] >= 0.90,
        summary=f"{len(dl)}人下载({v6} v6 / {cn} 国内): [" + ", ".join(f"{x:.2%}" for x in progress) + "]",
    )


def metadata_ready(t, files):
    return (
        t.get("state") not in ("metaDL", "forcedMetaDL")
        and t.get("pieces_num", 0) > 0
        and bool(files)
        and t.get("total_size", 0) > 0
        and sum(f["size"] for f in files) == t["total_size"]
    )


def probe_expired(p, now):
    if not p.get("zero_prio_set") or "meta_ready_ts" not in p:
        return False
    patience = PROBE_EDU if p.get("seen_edu") else PROBE_SEEN if p.get("seen_waiter") else PROBE_IDLE
    return now - p["meta_ready_ts"] >= patience and now - p.get("last_join", p["meta_ready_ts"]) >= PROBE_IDLE


def rank(row):
    s = row["swarm"]
    chinese = any(
        x in (row["name"] + " " + row.get("source", "")).lower() for x in ("duxiu", "chinese", "读秀", "中文")
    )
    return (
        row.get("rescue_priority", 3),
        not s["priority"],
        -s.get("edu6", 0),
        -s["cn6"],
        s["seeds"],
        not chinese,
        row["torrent_size_bytes"],
    )


def max_downloads(machine):
    return REMOTE_MAX_DOWNLOADS if machine == "remote" else MAX_DOWNLOADS


BONUS_MAX_AGE = 6 * 3600


def bonus_slot(entry, live, now):
    """Return a temporary slot until the first observed run ends or the grant expires."""
    if not entry:
        return 0, None
    if live:
        return 1, dict(entry, seen=True)
    if entry.get("seen") or now - entry["granted"] > entry.get("max_age", BONUS_MAX_AGE):
        return 0, None
    return 1, dict(entry)


def planned(items):
    return sum(f["size"] for f in items)


def local_charge(torrents, active, data_bytes=0, pikpak_bytes=0):
    # Single 256 GiB envelope: live selection (whole pieces), actual disk
    # floor, all PikPak staging incl .part, plus outstanding DAV reservations.
    selected = sum(int(t["size"]) for t in torrents.values())
    reserve = sum(o["reserve"] for a in active.values() for o in a.get("hot_orders",{}).values())
    for h, a in active.items():
        if "local" not in a["machines"]:
            continue
        items = a.get("plans", {}).get("local", [])
        selected += max(0, planned(items) - int(torrents.get(h, {}).get("size", 0)))
        if "b2_selected" in a:
            selected += max(
                0, a["b2_selected"].get("local", 0) - max(planned(items), int(torrents.get(h, {}).get("size", 0)))
            )
            b = a.get("batches", {}).get("local", {})
            reserve += b.get("scratch", 0) + (
                b.get("payload", 0) if b.get("phase") in ("pulling", "selecting", "between") else 0
            )
            continue
        done = set(a.get("done", {}).get("local", []))
        reserve += planned(f for f in items if f["index"] not in done)
    return max(selected, data_bytes) + pikpak_bytes + reserve


def capacity(machine, torrents, active, probes, free_home=None, protected=(), local_disk=(0, 0)):
    """Return free slots and *additional* bytes, reserving not-yet-selected plans too."""
    ours = {h: a for h, a in active.items() if machine in a["machines"]}
    external = {
        h
        for h, t in torrents.items()
        if h not in ours
        and not (machine == "local" and h in probes)
        and not (h in protected and t.get("progress") == 1 and t["size"] == t["completed"])
        and t["total_size"] > t["completed"]
    }
    slots = max_downloads(machine) - len(ours) - len(external)
    if machine == "local":
        warming = (
            {h: p for h, p in probes.items() if p.get("bt_wanted") and h not in ours}
            if isinstance(probes, dict)
            else {}
        )
        slots -= len(warming)
        extra = sum(max(0, p["bt_wanted"] - torrents.get(h, {}).get("size", 0)) for h, p in warming.items())
        used = local_charge(torrents, active, *local_disk) + extra
        return slots, max(0, LOCAL_LIMIT - used)
    if free_home is None:
        return 0, 0
    # Free space on the remote volume already reflects completed data. Reserve outstanding batches and external BT writes.
    remaining = sum(max(0, int(torrents[h]["size"]) - int(torrents[h]["completed"])) for h in external)
    for h, a in ours.items():
        if "b2_selected" in a:
            t = torrents.get(h, {})
            b = a.get("batches", {}).get(machine, {})
            remaining += max(
                int(t.get("amount_left", 0)), a["b2_selected"].get(machine, 0) - int(t.get("completed", 0))
            )
            remaining += b.get("scratch", 0) + (
                b.get("payload", 0) if b.get("phase") in ("pulling", "selecting", "between") else 0
            )
            continue
        done = set(a.get("done", {}).get(machine, []))
        pending = planned(f for f in a.get("plans", {}).get(machine, []) if f["index"] not in done)
        t = torrents.get(h, {})
        remaining += max(pending, int(t.get("amount_left", 0)))
    return slots, max(0, free_home - HOME_RESERVE - remaining)


def ceiling(total, fast, window=15):
    if not fast:
        return 60 * GIB
    return min(total * 40 // 100, max(2 * GIB, total * 15 // 100) + total * (window - 15) // 100)


def leaders(peers, limit=3):
    """Highest-progress live waiters; do not turn duplicate ports into extra targets."""
    by_ip = {}
    for p in peers:
        if waiting(p):
            ip = peer_ip(p)
            if ip not in by_ip or p["progress"] > by_ip[ip]["progress"]:
                by_ip[ip] = p
    return sorted(by_ip.values(), key=lambda p: (-p["progress"], not domestic(p), peer_ip(p)))[:limit]


def focus_pieces(top, availability, states, seeds):
    """Conservative inference, NOT the peer's bitfield. Pieces held only by
    complete seeds are missing from every connected downloader. Reject stale
    peer/availability samples inconsistent with the nearest peer's gap.
    """
    if not top or not availability or len(availability) != len(states) or min(availability) != seeds:
        return set()
    gap = round((1 - top[0]["progress"]) * len(availability))
    rare = {i for i, count in enumerate(availability) if count == seeds and states[i] == 0}
    if len(rare) > gap + 1:
        return set()
    return rare


def make_plan(
    files, availability, fast, budgets, window=15, previous=None, sentinel=None, piece_size=0, focus=None
):
    """Plan once across machines. Expansion never replaces previously budgeted files."""
    plans = {m: list((previous or {}).get(m, ())) for m in budgets}
    used = {m: planned(v) for m, v in plans.items()}
    old_ids = {f["index"] for items in plans.values() for f in items}
    left = ceiling(planned(files), fast, window) - sum(used.values())
    scores = []
    offsets = {}
    if focus and piece_size:
        # Do not infer byte offsets if padding/hidden files changed alignment.
        pos = 0
        for f in sorted(files, key=lambda x: x["index"]):
            offsets[f["index"]] = pos
            if f["size"] and (pos // piece_size, (pos + f["size"] - 1) // piece_size) != tuple(f["piece_range"]):
                offsets.clear()
                break
            pos += f["size"]
    for f in files:
        if f["size"] <= 0 or f["index"] in old_ids or f.get("progress", 0) >= 1:
            continue
        start, end = f["piece_range"]
        if not 0 <= start <= end < len(availability):
            raise ValueError("incomplete pieceAvailability")
        pieces = availability[start : end + 1]
        # Within the same availability tier prefer the most *usable* missing
        # pieces per byte. A boundary piece needs another file to verify it.
        hits = 0
        if focus:
            hits = sum(i in focus for i in range(start, end + 1))
            if offsets and hits:
                left_edge = offsets[f["index"]]
                right_edge = left_edge + f["size"]
                hits = sum(
                    i in focus for i in range((left_edge + piece_size - 1) // piece_size, right_edge // piece_size)
                )
        scores.append((min(pieces), -hits / f["size"], sum(pieces) / len(pieces), f["index"], f, hits))
    if sentinel is None:
        candidates = [f for low, _, _, _, f, _ in scores if low >= 1]
        if not candidates:
            return None, plans
        sentinel = min(candidates, key=lambda f: f["size"])["index"]
    # qBittorrent reports selected *whole pieces*, which can cost more than
    # the sum of files. Reserve both; the PikPak cap itself counts file bytes.
    by_id = {f["index"]: f for f in files}
    covered = {m: set() for m in budgets}
    for m, rows in plans.items():
        for row in rows:
            start, end = by_id[row["index"]]["piece_range"]
            covered[m].update(range(start, end + 1))
    remaining = dict(budgets)
    for low, _, _, idx, f, hits in sorted(scores):
        size = int(f["size"])
        if idx == sentinel or size > left:
            continue
        start, end = f["piece_range"]
        pieces = set(range(start, end + 1))
        costs = {
            m: max(size, len(pieces - covered[m]) * piece_size) + (size if m == "local" else 0) for m in budgets
        }
        options = [m for m in budgets if remaining[m] >= costs[m]]
        if not options:
            continue
        m = min(options, key=used.get)
        plans[m].append(dict(index=idx, size=size, name=f["name"], min_avail=low, focus_hits=hits))
        remaining[m] -= costs[m]
        covered[m].update(pieces)
        used[m] += size
        left -= size
    return sentinel, plans


def next_batch(items, files, done):
    current = {f["index"]: f for f in files}
    batch = []
    size = 0
    for f in items:
        i = f["index"]
        if i in done or current[i]["progress"] >= 1:
            continue
        if batch and (size + f["size"] > 500 * MIB or f["min_avail"] != batch[0]["min_avail"]):
            break
        batch.append(f)
        size += f["size"]
    return batch


def initialize(a, samples, now):
    """Start a new assessment; a legacy run keeps its original per-IP upload totals."""
    a.update(
        observed_from=now,
        last_progress_ts=now,
        last_expand_ts=now,
        empty_since=None,
        trial_seconds=0.0,
        trial_bytes=0,
        trial_ready=False,
        low_seconds=0.0,
        trial_passed=False,
        last_sample=now,
    )
    observe(a, samples, now, baseline=True)


def progress_violation(rec, progress, size):
    """Compare the best simultaneous report for an IP with its historical high."""
    # Ignore bytes from before this policy was installed (including legacy state).
    sent = rec["uploaded"] - rec.setdefault("cheat_base_up", rec["uploaded"])
    if not 0 < progress < 0.995 or sent < 64 * MIB:
        return None
    peak = rec["max_prog"]
    # Don't turn an exact 2.5 percentage point drop into a violation via float noise.
    if round(peak - progress, 9) > 0.025:
        return f"rewind({peak:.1%}->{progress:.1%},sent={sent // MIB}MiB)"
    if size > 0 and sent >= 256 * MIB:
        gain = max(0, round((max(progress, peak) - rec["first_prog"]) * size))
        if gain + 32 * MIB < 0.25 * sent:
            return f"ratio-cheat(prog={rec['first_prog']:.1%}->{progress:.1%},sent={sent // MIB}MiB)"
    return None


def observe(a, samples, now, baseline=False):
    """Count deltas per connection, attribute per IP, and require *continuous* live sightings."""
    records = a.setdefault("volunteers", {})
    first = a.setdefault("first_seen", {})
    for ip in a.get("initial_seed_ips", []):
        first[ip] = 1
    if now - a["last_sample"] > 45:
        # No evidence of continuous presence, absence or lack of progress across an outage.
        a.update(last_progress_ts=now, empty_since=None, trial_ready=False)
        for rec in records.values():
            rec.pop("online_since", None)
    a["last_sample"] = now
    current = {}
    raw = {}
    interested = set()
    speed = 0
    for machine, peers in samples.items():
        for endpoint, peer in peers.items():
            if not legitimate(peer):
                continue
            ip = peer_ip(peer)
            progress = float(peer["progress"])
            current[ip] = max(current.get(ip, 0), progress)
            if not 0 < progress <= 1:
                continue
            first.setdefault(ip, progress)
            if first[ip] >= 1:
                continue
            rec = records.setdefault(ip, dict(first_prog=first[ip], max_prog=first[ip], uploaded=0))
            if "uploaded" not in rec:  # old relay_state.json
                rec["uploaded"] = rec.get("acc_up", 0) + sum(rec.get("last_raw_up_by_m", {}).values())
                rec.pop("graduated_ts", None)
            rec["domestic"] = domestic(peer)
            if rec["domestic"]:
                speed += int(peer.get("up_speed", 0))
            key = f"{machine}:{endpoint}"
            received = max(0, int(peer.get("downloaded") or 0))
            previous_dl = rec.setdefault("raw_dl", {}).get(key, 0)
            rec["raw_dl"][key] = received
            rec["downloaded"] = rec.get("downloaded", 0) + (
                received - previous_dl if received >= previous_dl else received
            )
            if "d" in str(peer.get("flags", "")):
                interested.add(ip)
            count = int(peer.get("uploaded", 0))
            # qBittorrent can retain the same counter when a disconnected
            # endpoint reappears. Keep its baseline even across an empty poll.
            previous = rec.get("raw", {}).get(key)
            if previous is None:
                previous = rec.get("last_raw_up_by_m", {}).pop(machine, 0)
            if not baseline:
                rec["uploaded"] += count - previous if count >= previous else count
            raw.setdefault(ip, {})[key] = count
    # Evaluate once per IP after combining all connections on both receivers.
    live = set()
    for ip, progress in current.items():
        rec = records.get(ip)
        if not rec or rec.get("cheater") or not progress:
            continue
        reason = progress_violation(rec, progress, a["torrent_size_bytes"])
        if (not reason and ip in interested and 0.05 <= progress < 0.995
                and not rec.get("downloaded") and rec["uploaded"] >= 512 * MIB):
            reason = f"zero-share-leech(prog={progress:.1%},sent={rec['uploaded'] // MIB}MiB,dl=0B)"
        if reason:
            rec["cheater"] = reason
        elif 0.01 <= progress < 1 and first.get(ip, 1) <= 0.999:
            live.add(ip)
    a["live_real"] = len(live)
    live_cn = sum(records[ip]["domestic"] for ip in live)
    a["live_cn"] = live_cn
    if a["live_real"]:
        a["empty_since"] = None
    elif a["empty_since"] is None:
        a["empty_since"] = now
    if live_cn:
        a["no_cn_since"] = None
    elif a.get("no_cn_since") is None:
        a["no_cn_since"] = now
    stable = online = domestic_up = total_vol_up = 0
    graduated_count = graduated_ready = 0
    for ip, rec in records.items():
        rec.setdefault("raw", {}).update(raw.get(ip, {}))
        progress = current.get(ip, 0)
        if "uploaded" not in rec:
            rec["uploaded"] = rec.get("acc_up", 0) + sum(rec.get("last_raw_up_by_m", {}).values())
            rec.pop("graduated_ts", None)
        if rec.get("domestic") and (":" not in ip or ip.startswith(CN_V6)):
            domestic_up += rec["uploaded"]
        # Preserve the physical byte ledger, but don't let flagged uploads reset
        # the stall timer or re-earn graduation, even after a reconnect at 100%.
        if rec.get("cheater"):
            rec.pop("online_since", None)
            rec.pop("graduated_ts", None)
            continue
        total_vol_up += rec["uploaded"]
        if progress > rec["max_prog"]:
            if progress >= 0.01 and rec["max_prog"] > 0:
                a["last_progress_ts"] = now
            rec["max_prog"] = progress
        gap = max(1, round((1 - rec["first_prog"]) * a["torrent_size_bytes"]))
        eligible = (
            rec["first_prog"] < 1
            and first.get(ip, 0) < 1
            and (rec["uploaded"] >= 100 * MIB or 10 * rec["uploaded"] >= 3 * gap)
        )
        if ip in current and progress > 0:
            rec["last_seen_ts"] = now
        if 0 < progress < 1 and rec.get("graduated_ts") is not None:
            # If a previously graduated IP reconnects incomplete, revoke graduation credit.
            rec.pop("graduated_ts", None)
        if progress == 1 and eligible:
            rec.setdefault("graduated_ts", now)
            rec.setdefault("online_since", now)
            online += 1
            stable += now - rec["online_since"] >= 300
        else:
            rec.pop("online_since", None)
            if (
                eligible
                and ip not in current
                and rec.get("max_prog", 0) >= 0.9995
                and rec.get("first_prog", 1) < 0.995
                and now - rec.get("last_seen_ts", 0) >= 60
            ):
                # Final 1-2 pieces completed between polls before seed socket closed.
                rec.setdefault("graduated_ts", rec.get("last_seen_ts", now))
        if eligible and rec.get("graduated_ts") is not None:
            graduated_count += 1
            if now - rec["graduated_ts"] >= 300:
                graduated_ready += 1
    if not baseline and total_vol_up - a.get("last_up_milestone", total_vol_up) >= 4 * MIB:
        a["last_up_milestone"] = total_vol_up
        a["last_progress_ts"] = now
    elif "last_up_milestone" not in a or total_vol_up < a["last_up_milestone"]:
        a["last_up_milestone"] = total_vol_up
    a.update(
        domestic_bytes=domestic_up,
        online=online,
        stable=stable,
        graduated_count=graduated_count,
        graduated_ready=graduated_ready,
    )
    a["domestic_speed"] = speed


def can_supply(torrent, peers):
    """Use qBittorrent's verified piece count, not folder size or DAV bytes.

    relevance = fraction of the pieces *we lack* that the peer holds.
    Subtract the pieces neither side has from the peer's total gap to
    estimate the number only we have. Ignore inconsistent snapshots.
    """
    if torrent.get("state") not in {"uploading", "stalledUP", "forcedUP", "downloading", "stalledDL", "forcedDL"}:
        return False
    total = int(torrent.get("pieces_num", 0))
    have = int(torrent.get("pieces_have", 0))
    if not 0 < have <= total:
        return False
    for peer in peers:
        if not legitimate(peer) or not 0.01 <= peer["progress"] < 1 or not domestic(peer):
            continue
        if set(str(peer.get("flags", "")).split()) & {"u", "U"} or peer.get("up_speed", 0) > 0:
            return True
        relevance = peer.get("relevance")
        if relevance is None or not 0 <= relevance <= 1:
            continue
        missing = round((1 - peer["progress"]) * total)
        both_missing = round((1 - relevance) * (total - have))
        if 0 < missing - both_missing <= have:
            return True
    return False


def trial_tick(a, now, ready):
    """Count only intervals bounded by two uploadable snapshots (one clock per swarm)."""
    previous = a.get("trial_ready", False)
    elapsed = now - a.get("trial_sample_ts", now)
    uploaded = a["domestic_bytes"]
    if ready and a.get("trial_started_ts") is None:
        a["trial_started_ts"] = now
    if previous and ready and 0 < elapsed <= 45:
        if not a["trial_passed"]:
            a["trial_seconds"] = a.get("trial_seconds", 0) + elapsed
            a["trial_bytes"] = a.get("trial_bytes", 0) + max(0, uploaded - a.get("trial_last_bytes", uploaded))
        elif a.get("domestic_speed", 0) < MIB and a.get("trial_last_speed", 0) < MIB:
            a["low_seconds"] = a.get("low_seconds", 0) + elapsed
    if a.get("domestic_speed", 0) >= MIB:
        a["low_seconds"] = 0
    a.update(
        trial_sample_ts=now,
        trial_last_bytes=uploaded,
        trial_ready=ready,
        trial_last_speed=a.get("domestic_speed", 0),
    )


def verdict(a, now):
    if a["stable"] >= 2:
        return "毕业"
    if a["online"] >= 2:
        return None  # don't interrupt a live graduation hold
    if a["empty_since"] is not None and now - a["empty_since"] >= 600:
        return "放弃·没人等"
    if a["fast"]:
        if now - a["observed_from"] < 600:
            return None
        stalled = now - a["last_progress_ts"]
        if a["live_real"] and stalled >= 600 and a["window"] < 40 and now - a["last_expand_ts"] >= 60:
            return "expand"
        if stalled >= 900:
            return "放弃·没进展"
        return None
    if not a["trial_passed"]:
        elapsed = a.get("trial_seconds", 0)
        if elapsed < 600:
            return None
        if a["trial_bytes"] / elapsed < 300 * 1024:
            return "放弃·没进展"
        a["trial_passed"] = True
        a["low_seconds"] = 0
    if a.get("low_seconds", 0) >= 1800:
        return "放弃·没进展"
    return None


def bt_hosts(task, space):
    """Decide before enabling payload. Keep existing pieces on their original host."""
    if task.get("bt_wanted"):
        return ["local"] if "local" in space else []
    eligible = [m for m, (slots, budget) in space.items() if slots > 0 and budget > 0]
    # Prefer a full fit, then more free slots; when tied use the remote uplink.
    eligible.sort(key=lambda m: (space[m][1] < task.get("torrent_size_bytes", 0), -space[m][0], m != "remote"))
    return eligible if task.get("swarm", {}).get("cn6", 0) >= 5 else eligible[:1]
