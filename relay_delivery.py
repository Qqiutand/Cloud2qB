"""One bounded wave, DAV on local for both receivers. Never opens a qB data path."""

import hashlib
import time
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED

import pikpak_supplement as ps
import relay_b2 as b2
import relay_flow as flow
import relay_hot as hot
import relay_policy as policy


def folder(h, m, create=False):
    if not policy.valid_hash(h) or m not in ("local", "remote"):
        raise ValueError("invalid hot scope")
    root = ps.PIKPAK_DIR / "_hot" / h / m
    if root.resolve() != root:
        raise ValueError("unexpected path")
    if create:
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
    return root


def meter_for(h, m, order):
    token = order["batch_id"]
    if len(token) != 32 or any(c not in "0123456789abcdef" for c in token):
        raise ValueError("bad meter id")
    path = folder(h, m, True) / (".meter-" + token)
    if path.is_symlink():
        raise ValueError("symlink")
    return ps.BatchMeter(path, order.get("meter_limit", order["limit"]))


def plan(cli, a, m, targets, count, room, quota):
    h = a["btih"]
    ti = b2.metadata(cli, h)
    files = {f["index"]: f for f in cli.files(h)}
    selected = {f["index"] for f in a["plans"][m]}
    if {i for i, f in files.items() if f["priority"]} != selected:
        raise RuntimeError("BT selection changed")
    jobs = []
    total = 0
    for i in targets:
        job = b2.piece_job(ti, files, i, a["sentinel_idx"])
        if not job or not b2.indexes([job]) <= selected:
            continue
        if a.get('cloud_source') == 'baidu_webdav' and not all(
            part['index'] in a['book_indexes'] for part in job['parts']
        ):
            continue
        cost = total + job["length"]
        if cost > quota or 2 * cost + (len(jobs) + 1) * policy.MIB > room:
            continue
        total = cost
        jobs.append(job)
        if len(jobs) >= count:
            break
    return jobs


def capture(cli, h, targets):
    # Record actual counters immediately before offering data, not at DAV dispatch.
    return {
        k: (ip, p.get("uploaded", 0))
        for k, p in cli.peers(h).items()
        if (ip := policy.peer_ip(p)) in targets
        and policy.legitimate(p)
        and 0.01 <= p["progress"] < 1
    }


def fetch_piece(job, root, cache_only, auth, remote, stats, meter):
    path = root / (".verified-" + str(job["piece"]))
    if path.is_symlink():
        raise ValueError("symlink")
    if (
        path.exists()
        and path.stat().st_size == job["length"]
        and hashlib.sha1(path.read_bytes()).hexdigest() == job["digest"]
    ):
        return job
    if cache_only:
        raise ValueError("missing or corrupted cached piece")
    ps.download_dav(
        ps.build_webdav_opener(None),
        ps.DEFAULT_WEBDAV_URL,
        auth,
        remote,
        job["parts"],
        path,
        stats,
        meter,
        max_retries=5,
        digest=job["digest"],
    )
    return job


def deliver(cli, h, order, auth, remote, raw, log):
    m = cli.label
    root = folder(h, m, True)
    meter = meter_for(h, m, order)
    stats = ps.PullStats()
    served = []
    accepted = []
    verified = []
    baseline = {}
    stamp = None

    def fetch(job):
        return fetch_piece(
            job, root, order.get("cache_only"), auth, remote, stats, meter
        )

    def stream(pending):
        # One session per wave: opening a new port per piece can hit qB's
        # reconnect cooldown. Feed each verified piece as soon as it arrives.
        nonlocal baseline, stamp
        while pending:
            ready, pending = wait(pending, return_when=FIRST_COMPLETED)
            group = []
            for task in ready:
                try:
                    group.append(task.result())
                except Exception as exc:
                    log(f"RANGE {m} {h[:10]} {type(exc).__name__}")
            if not group:
                continue
            verified.extend(j["piece"] for j in group)
            states = cli.get_json("/api/v2/torrents/pieceStates?hash=" + h)
            current = capture(cli, h, order["leaders"])
            if not current:
                continue
            for job in group:
                if states[job["piece"]] != 0:
                    continue
                if stamp is None:
                    stamp = time.time()
                    baseline = current
                yield job

    with ThreadPoolExecutor(max_workers=flow.MAX_REQUESTS) as pool:
        pending = {pool.submit(fetch, j) for j in order["jobs"]}
        try:
            result = hot.feed(
                cli,
                h,
                raw,
                stream(pending),
                root,
                root,
                timeout=35,
                receiver_port=order.get("receiver_port"),
            )
            served.extend(result.served_ids)
            accepted.extend(result)
            if stamp:
                log(
                    f"HOT {m} {h[:10]} verified={verified} qB={list(result)} served={result.served_ids} elapsed={time.time() - stamp:.2f}s"
                )
        except Exception as exc:
            log(f"HOT {m} {h[:10]} {type(exc).__name__}")
    if not served:
        stamp = None
        baseline = {}
    if meter.broken:
        raise RuntimeError("meter failed")
    network = stats.summary(
        sum(j["length"] for j in order["jobs"] if j["piece"] in verified)
    )
    network.update(read_bytes=meter.pulled, uncertain_bytes=meter.uncertain)
    dav_seconds = max(stats.last_finishes.values(), default=stats.start) - stats.start
    network.update(
        dav_seconds=round(dav_seconds, 2),
        dav_kib_s=round(meter.pulled / max(0.001, dav_seconds) / 1024, 1),
    )
    if order.get("cache_only"):
        network.update(fresh_bytes=0, effective_kib_s=0)
    return dict(
        network=network,
        served=served,
        accepted=accepted,
        verified=verified,
        baseline=baseline,
        ts=stamp,
    )


def settle(a, m, order, result, now):
    state = a["flows"][m]
    network = result["network"]
    records = a["volunteers"]
    ids = set(result["served"]) & set(result["accepted"]) & set(result["verified"])
    a["reintroduced_ids"] = sorted(set(a.get("reintroduced_ids", [])) | ids)
    size = sum(j["length"] for j in order["jobs"] if j["piece"] in ids)
    paid = network["read_bytes"] + network["uncertain_bytes"]
    if size or paid:
        flow.report_delivery(
            state, result["ts"] or now, paid, size, order["leaders"], records
        )
        state["raw_baseline"] = result["baseline"]
        state["baseline"] = {}
        if not paid:
            state["last_cost"] = size  # previously billed, never charge this twice
    if size:
        state.pop("blocked", None)
        state["cache_failures"] = 0
    elif order.get("cache_only"):
        state["cache_failures"] = state.get("cache_failures", 0) + 1
        state["cache_after"] = now + 60
    else:
        state["retry_after"] = now + 30
    # Restrict uptake to the targeted connections, observed on this receiver.
    # A new connection's cumulative counter must never look like a fresh burst.
    state["verified"] = result["verified"]
    state["served"] = sorted(ids)
    state["accepted"] = result["accepted"]
    if not order.get("cache_only"):
        for j in order["jobs"]:
            if j["piece"] not in result["verified"]:
                state.setdefault("cooling", {})[str(j["piece"])] = now + 300
    if not size and result["verified"] and not order.get("cache_only"):
        state["blocked"] = "verified but no transport evidence"
    a.setdefault("last_network", {})[m] = network


def uptake(state, peers, now):
    raw = state.get("raw_baseline", {})
    if not raw:
        return
    before = state.setdefault("baseline", {})
    records = {}
    for k, (ip, base) in raw.items():
        if (
            k not in peers
            or policy.peer_ip(peers[k]) != ip
            or not policy.legitimate(peers[k])
        ):
            continue
        before.setdefault(k, base)
        records[k] = {"uploaded": peers[k].get("uploaded", 0)}
    flow.feedback(state, records, now)
    if now - state["feedback_ts"] > flow.WINDOW and state.get("debt", 0) == 0:
        state.pop("raw_baseline", None)
