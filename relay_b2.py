"""B2 planning. libtorrent is only a .torrent reader; qBittorrent owns the swarm."""

from functools import lru_cache

from tools import relay_batch as batch
import relay_policy as policy
from relay_policy import MIB

MODE = "B2 精准补片"
SCAN = 15


def allowance(a, machine):
    """Reserve the other worker's *unspent* limit, never its selected file sizes."""
    cap = policy.ceiling(a["torrent_size_bytes"], a["fast"], a["window"])
    left = cap - a.get("pulled_bytes", 0) - a.get("uncertain_bytes", 0)
    for m, b in a.get("batches", {}).items():
        if m != machine and b.get("phase") in RESERVED:
            left -= max(0, b.get("limit", policy.planned(b.get("items", []))) - b.get("credited", 0))
    return max(0, left)


def batch_size(progress, left):
    if progress >= 0.99:
        return left  # the ranked list itself is limited to the leader's remaining gap
    return min(left, (128 if progress >= 0.90 else 500) * MIB)


def ranked(progress, availability, states, seeds):
    """Only infer a common gap from a consistent sample. Never guess a near-finisher's bitmap."""
    if not availability or len(states) != len(availability) or not 0.01 <= progress < 1:
        return []
    if min(availability) < seeds or seeds < 0:
        return []
    gap = round((1 - progress) * len(states))
    if gap <= 0:
        return []
    rare = [i for i, count in enumerate(availability) if count == seeds and states[i] != 2]
    if len(rare) > gap:
        return []  # stale swarm after stop/reconnect
    if rare or progress >= 0.90:
        return sorted(rare, key=lambda i: states[i] == 1)
    # Ordinary swarms may have no universal holes. Only take the rarest tier.
    low = min(availability)
    return [i for i, count in enumerate(availability) if count == low and states[i] == 0][:gap]


def file_row(f, availability):
    lo, hi = f["piece_range"]
    if not 0 <= lo <= hi < len(availability) or not batch.safe_name(f["name"]):
        raise ValueError("bad qB file map")
    return dict(
        index=f["index"],
        name=f["name"],
        size=f["size"],
        piece_range=[lo, hi],
        min_avail=min(availability[lo : hi + 1]),
        focus_hits=1,
    )


def bootstrap(files, availability, budgets, piece_size):
    """Select one small rare BT file per host to keep peer discovery live on handoff.
    This is not a DAV order. Subsequent selections are driven by actual piece ranges.
    """
    rows = [file_row(f, availability) for f in files if f["size"] > 0]
    candidates = [f for f in rows if f["min_avail"] > 0]
    if not candidates:
        return None, {}
    sentinel = min(candidates, key=lambda f: f["size"])["index"]
    rows = sorted((f for f in rows if f["index"] != sentinel), key=lambda f: (f["min_avail"], f["size"]))
    plans = {}
    for m, room in budgets.items():
        for f in rows:
            lo, hi = f["piece_range"]
            if (hi - lo + 2) * piece_size + f["size"] <= room:
                plans[m] = [f]
                rows.remove(f)
                break
    return sentinel, plans


@lru_cache(maxsize=12)
def metadata(cli, h):
    import libtorrent as lt

    if not policy.valid_hash(h):
        raise ValueError("invalid B2 hash")
    ti = lt.torrent_info(lt.bdecode(cli.get_bytes("/api/v2/torrents/export?hash=" + h)))
    if not ti.info_hashes().has_v1():
        raise NotImplementedError("no SHA-1 metadata")
    if str(ti.info_hashes().v1) != h:
        raise ValueError("B2 infohash mismatch")
    return ti


def piece_job(ti, files, i, sentinel):
    length = ti.piece_size(i)
    parts = []
    fs = ti.layout()
    for span in ti.map_block(i, 0, length):
        idx = span.file_index
        if idx == sentinel:
            return None
        f = files[idx]
        if (
            fs.file_path(idx) != f["name"]
            or fs.file_size(idx) != f["size"]
            or not batch.safe_name(f["name"])
            or not 0 <= span.offset < span.offset + span.size <= f["size"]
        ):
            raise ValueError("B2 file mapping mismatch")
        parts.append(dict(index=idx, name=f["name"], size=f["size"], offset=span.offset, length=span.size))
    if not parts or sum(p["length"] for p in parts) != length:
        raise ValueError("incomplete piece mapping")
    return dict(piece=i, length=length, digest=ti.hash_for_piece(i).hex(), parts=parts)


def indexes(jobs):
    return {p["index"] for j in jobs for p in j.get("parts", [j])}


def selection_bytes(rows, piece_size):
    pieces = set()
    for row in rows:
        lo, hi = row["piece_range"]
        pieces.update(range(lo, hi + 1))
    return len(pieces) * piece_size


def plan(ti, files, scan, selected, sentinel, left, room, fallback=False):
    """Storage: reserve new whole BT selections plus sidecars and atomic sparse copies.
    DAV: charge only bytes read. The same selected file can receive many later pieces.
    """
    rows = {f["index"]: f for f in files}
    pa = scan["availability"]
    if len(pa) != len(scan["states"]):
        raise ValueError("inconsistent piece snapshots")
    size = scan["piece_size"]
    if not fallback and (ti.num_pieces() != len(pa) or ti.piece_length() != size):
        raise ValueError("inconsistent B2 metadata")
    covered = set()
    for idx in selected:
        lo, hi = rows[idx]["piece_range"]
        covered.update(range(lo, hi + 1))
    items = {}
    jobs = []
    added = scratch = payload = 0
    limit = batch_size(scan["progress"], left)
    target_ids = set(scan["targets"])
    for i in scan["targets"]:
        if scan["states"][i] == 2:
            continue
        if fallback:
            ids = {idx for idx, f in rows.items() if f["piece_range"][0] <= i <= f["piece_range"][1] and f["size"]}
            if sentinel in ids:
                continue
            ids = {idx for idx in ids if rows[idx]["progress"] < 1} - items.keys()
            # Do not multiply DAV spending by fetching a sparse gap's whole file.
            if any(
                any(
                    piece not in target_ids
                    for piece in range(rows[idx]["piece_range"][0], rows[idx]["piece_range"][1] + 1)
                )
                for idx in ids
            ):
                continue
            n = sum(rows[idx]["size"] for idx in ids)
        else:
            j = piece_job(ti, rows, i, sentinel)
            if not j:
                continue
            ids = indexes([j])
            n = j["length"]
        if not n or payload + n > limit:
            continue
        more = set()
        for idx in ids - items.keys():
            lo, hi = rows[idx]["piece_range"]
            more.update(range(lo, hi + 1))
        cost = len(more - covered) * size
        tmp = 0 if fallback else max(scratch, max(rows[idx]["size"] for idx in ids))
        if added + cost + tmp + payload + n > room:
            continue
        for idx in ids - items.keys():
            items[idx] = file_row(rows[idx], pa)
        covered.update(more)
        added += cost
        scratch = tmp
        payload += n
        if not fallback:
            jobs.append(j)
        if payload == limit:
            break
    return dict(items=list(items.values()), pending_ranges=jobs, payload=payload, scratch=scratch)


def observe(history, now, peers, seeds, availability):
    """One host, three distinct observations. Never equate an empty swarm with loss.
    pieceAvailability counts connected peers, not our own completed pieces.
    """
    live = {policy.peer_ip(p): p["progress"] for p in peers if policy.legitimate(p) and 0.01 <= p["progress"] < 1}
    n = len(availability)
    if not n or not live or seeds < 0 or min(availability) < seeds or (not seeds and max(availability) == 0):
        history.clear()
        return None
    # The number of common holes cannot exceed the nearest waiter's gap.
    holes = [i for i, v in enumerate(availability) if v == seeds]
    if len(holes) > round((1 - max(live.values())) * n) + 1:
        history.clear()
        return None
    if history and (history[-1]["n"] != n or now - history[-1]["ts"] > 45 or now < history[-1]["ts"]):
        history.clear()
    if history and now - history[-1]["ts"] < SCAN:
        return None
    history.append(dict(ts=now, n=n, live=live, seeds=seeds, holes=holes))
    del history[:-3]
    if len(history) < 3:
        return None
    common = set.intersection(*(set(x["holes"]) for x in history))
    counts = [x["seeds"] for x in history]
    shared = set.intersection(*(set(x["live"]) for x in history))
    slow = [ip for ip in shared if (live[ip] - history[0]["live"][ip]) * n <= 1.01]
    zero = common if max(counts) == 0 else set()
    # Count the *same* stalled leaders, not total connections or somebody
    # else's progress. A complete peer is not necessarily delivering to them.
    stalled = [
        ip
        for ip in slow
        if min(x["live"][ip] for x in history) >= 0.90
        and max(x["live"][ip] for x in history) - min(x["live"][ip] for x in history) <= 1.01 / n
    ]
    assist = bool(common and not zero and (len(stalled) >= 2 or any(live[ip] >= 0.99 for ip in stalled)))
    if zero:
        priority = 0 if sum(live[ip] >= 0.99 for ip in slow) >= 2 else 1
    elif assist:
        priority = 2
    elif common and max(counts) == 1 and (min(counts) == 0 or (shared and len(slow) == len(shared))):
        priority = 2
    else:
        priority = 3
    # External coverage must hold at every observation. An intermittent
    # non-overlapping gap is not proof of complete external coverage.
    complete = all(x["seeds"] or not x["holes"] for x in history)
    return dict(
        priority=priority,
        missing=len(zero),
        assist=assist,
        stalled_leaders=len(stalled),
        common=common if priority < 3 else set(),
        coverage=True if complete else (False if zero else None),
        time=now,
    )


def recovery(a, now):
    # With two cooperating clients they could see each other as providers.
    # Do not infer independent coverage in that case.
    if len(a.get("machines", ())) != 1:
        return None
    sample = a.get("coverage_sample", {})
    if not 0 <= now - sample.get("time", -1000) <= 45:
        return None
    return sample.get("coverage")


def confirm(a, state, states):
    """Credit only actual non-BT replacements that survived qB's own recheck."""
    ids = set(state.get("patched_ids", ()))
    verified = {i for i in ids if states[i] == 2}
    a["reintroduced_ids"] = sorted(set(a.get("reintroduced_ids", ())) | verified)
    return len(verified), len(ids - verified)


# Both hosts use the same PikPak account. Decimal TB, not TiB. There is no
# automatic reset without knowing the account's actual billing boundary.
ACCOUNT_CAP = 4_000_000_000_000
WAVE = 5
RESERVED = ("selecting", "pulling", "between")


def shared_remaining(daily, active, prior=0, uncertain=0):
    if prior < 0 or uncertain < 0 or any(v < 0 for v in daily.values()):
        raise ValueError("invalid downlink usage")
    remaining = ACCOUNT_CAP - prior - uncertain - sum(daily.values())
    for a in active.values():
        if a.get('cloud_source') == 'baidu_webdav':
            continue  # includes crash-recovery and in-flight whole-book reservations
        for bank in a.get("hot_orders", {}).values():
            if "entries" in bank:
                remaining -= sum(
                    o["limit"]
                    for o in bank["entries"].values()
                    if o.get("cloud_source") != "baidu_webdav"
                )
            elif bank.get("cloud_source") != "baidu_webdav":
                remaining -= bank["limit"]
        for b in a.get("batches", {}).values():
            if b.get("phase") in RESERVED:
                remaining -= max(0, b.get("limit", policy.planned(b.get("items", []))) - b.get("credited", 0))
    return max(0, remaining)


def supply(scan):
    return scan.get("priority", 3) <= 1 or (scan.get("priority") == 2 and scan.get("assist") is True)


def wave(state, scan):
    """Separate the merge window from the network window. Never refill the
    queue from a stale target list or keep downloading after seeds return.
    """
    wanted = set(scan["targets"]) if supply(scan) else set()
    jobs = [j for j in state.pop("remaining", []) if j["piece"] in wanted]
    state.update(pending_ranges=jobs[:WAVE], remaining=jobs[WAVE:], planned_at=scan["ts"])
    return bool(state["pending_ranges"])


def bt_plan(files, availability, piece_size, budgets, previous=None, sentinel=None, have=()):
    """BT is not a DAV order. Select the whole pack when space permits.
    Keep an independently skippable piece inside the sentinel, not a tiny
    file whose bytes qB must fetch anyway with its two neighbours.
    """
    rows = {f["index"]: file_row(f, availability) for f in files if f["size"] > 0}
    owned = {f["index"]: m for m, items in (previous or {}).items() for f in items}
    choices = []
    for i, f in rows.items():
        lo, hi = f["piece_range"]
        if i in owned or f["min_avail"] < 1 or hi - lo < 2:
            continue
        if have and all(have[j] == 2 for j in range(lo + 1, hi)):
            continue
        choices.append(i)
    if choices:
        sentinel = min(
            choices, key=lambda i: (i != sentinel, -rows[i]["min_avail"], rows[i]["size"])
        )
    elif sentinel is None:
        return None, {}
    if sentinel in owned or sentinel not in rows:
        raise ValueError("invalid BT sentinel")
    plans = {m: [] for m in budgets}
    remaining = dict(budgets)
    covered = {m: set() for m in budgets}
    for i, m in owned.items():
        f = rows[i]
        plans[m].append(f)
        lo, hi = f["piece_range"]
        covered[m].update(range(lo, hi + 1))
    # Retain all earlier selections. If capacity is tight, start with
    # available pieces and stay within the additional whole-piece budget.
    pending = sorted(
        (f for i, f in rows.items() if i != sentinel and i not in owned),
        key=lambda f: (not f["min_avail"], f["min_avail"], f["index"]),
    )
    for f in pending:
        lo, hi = f["piece_range"]
        pieces = set(range(lo, hi + 1))
        costs = {m: len(pieces - covered[m]) * piece_size for m in budgets}
        candidates = [m for m in budgets if costs[m] <= remaining[m]]
        if not candidates:
            continue
        m = min(candidates, key=lambda m: len(covered[m]))
        plans[m].append(f)
        covered[m].update(pieces)
        remaining[m] -= costs[m]
    return sentinel, {m: items for m, items in plans.items() if items}


def rotate_sentinel(
    files,
    availability,
    piece_size,
    plans,
    m,
    sentinel,
    have,
    wanted_pieces,
    pending=(),
    min_floor=0,
    allow_release=False,
):
    """Rotate sentinel on machine m when the current sentinel blocks needed pieces.

    Returns (new_sentinel, new_plan, new_selected_bytes, delta_bytes) or None.
    """
    if sentinel is None or m not in plans:
        return None
    rows = {f["index"]: file_row(f, availability) for f in files if f["size"] > 0}
    if sentinel not in rows:
        return None
    s_lo, s_hi = rows[sentinel]["piece_range"]
    wanted = set(wanted_pieces)
    blocked = {i for i in wanted if s_lo <= i <= s_hi}
    if not blocked:
        return None
    old_plan = list(plans[m])
    old_ids = {f["index"] for f in old_plan}
    if sentinel in old_ids:
        return None
    other_owned = {
        f["index"] for om, items in plans.items() if om != m for f in items
    }
    if sentinel in other_owned:
        return None
    old_bytes = selection_bytes(old_plan, piece_size)
    avoid = wanted | set(pending)
    candidates = []
    for item in old_plan:
        idx = item["index"]
        row = rows.get(idx)
        if not row or idx in other_owned:
            continue
        lo, hi = row["piece_range"]
        if hi - lo < 2:
            continue
        if have and not any(
            0 <= j < len(have) and have[j] == 0 for j in range(lo + 1, hi)
        ):
            continue
        if row["min_avail"] <= min_floor:
            continue
        if any(j in avoid for j in range(lo, hi + 1)):
            continue
        candidates.append(row)
    if candidates:
        chosen = min(candidates, key=lambda r: (-r["min_avail"], r["size"], r["index"]))
        new_plan = [item for item in old_plan if item["index"] != chosen["index"]]
        new_plan.append(rows[sentinel])
        new_bytes = selection_bytes(new_plan, piece_size)
        return chosen["index"], new_plan, new_bytes, max(0, new_bytes - old_bytes)
    if allow_release and blocked == wanted:
        new_plan = old_plan + [rows[sentinel]]
        new_bytes = selection_bytes(new_plan, piece_size)
        return None, new_plan, new_bytes, max(0, new_bytes - old_bytes)
    return None
