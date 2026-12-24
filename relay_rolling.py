"""Shared DAV slots and independent qB delivery. Only the daemon writes relay_state."""

from collections import defaultdict, deque
from concurrent.futures import Future, ThreadPoolExecutor
from threading import Lock
import os
import time

import pikpak_supplement as ps
import relay_delivery as delivery
import relay_baidu as bd
import relay_broker as broker
import relay_flow as flow
import relay_hot as hot
import relay_policy as policy


def reserve(bank):
    entries = bank["entries"].values()
    bank["limit"] = sum(o["limit"] for o in entries)
    bank["reserve"] = sum(o["reserve"] for o in entries)


def enqueue(bank, jobs, leaders, cache):
    orders = []
    for j in jobs:
        token = j.pop("lease_id", None) or os.urandom(16).hex()
        order = dict(
            batch_id=token,
            job=j,
            limit=0 if cache else j["length"],
            meter_limit=0 if cache else 2 * j["length"],
            reserve=2 * j["length"] + policy.MIB,
            cache_only=cache,
            leaders=leaders,
        )
        bank.setdefault("entries", {})[token] = order
        if 'book_limit' in j and not cache:
            order.update(limit=j['book_limit'], meter_limit=j['book_limit'])
            order['book_files'] = j.pop('book_files', {})
        if j.get("allow_partial"):
            order["allow_partial"] = True
        orders.append(order)
    reserve(bank)
    return orders


def recovered(h, m, order):
    # Never replay a paid request after a process interruption.
    meter = delivery.meter_for(h, m, order)
    return dict(
        network=dict(read_bytes=meter.pulled, uncertain_bytes=meter.uncertain),
        status="interrupted",
        baseline={},
        ts=None,
    )


def _job_files(remote, order):
    parts = order["job"].get("parts") or ()
    return tuple(
        sorted(
            {
                f"{remote}/{p['name']}"
                for p in parts
                if isinstance(p, dict) and p.get("name")
            }
        )
    )


class Dispatcher:
    """File-aware priority round-robin DAV scheduler + AIMD concurrency + independent qB feeders.

    Prevents worker threads from sleeping on per-file semaphores or stalling behind FIFO
    head-of-line blocks, while running Baidu whole-book reads concurrently on `self.books`.
    """

    def __init__(self, log):
        self.log = log
        self.dav = ThreadPoolExecutor(
            max_workers=flow.MAX_REQUESTS, thread_name_prefix="relay-dav"
        )
        self.cache_pool = ThreadPoolExecutor(
            max_workers=8, thread_name_prefix="relay-cache"
        )
        self.feeders = ThreadPoolExecutor(
            max_workers=12, thread_name_prefix="relay-feed"
        )
        self.books = ThreadPoolExecutor(max_workers=1, thread_name_prefix="relay-books")
        self.reader = bd.Reader()
        self.broker = broker.ClaimStore(ps.PIKPAK_DIR / "bd_claims.json")
        self.lock = Lock()
        self.ready = defaultdict(deque)
        self.running = set()
        self.grants = {}
        self.busy = 0
        self.dispatched_dav = 0
        self.pending_dav = defaultdict(deque)
        self.rr_keys = deque()
        self.key_priority = {}
        self.file_inflight = defaultdict(int)
        self.target_workers = flow.MAX_REQUESTS
        self.min_workers = getattr(flow, "MIN_WORKERS", 8)
        self.per_file_limit = getattr(flow, "PER_FILE_CONCURRENCY", 4)
        self.ramp_after = 0.0
        self.clean_streak = 0
        self.recent_fails = deque()

    def _allowed_locked(self, key, i):
        expires, ids = self.grants.get(key, (0, ()))
        return time.time() <= expires and i in ids

    def authorize(self, key, targets, now):
        with self.lock:
            if targets:
                self.grants[key] = (now + getattr(flow, "GRANT_TTL", 180), set(targets))
            else:
                self.grants.pop(key, None)

    def allowed(self, key, i):
        with self.lock:
            return self._allowed_locked(key, i)

    def _on_fetch_done(self, future, cli, h, order, raw, port, done):
        try:
            item = future.result()
            if item["status"] != "verified":
                self.broker.release(h, order["job"]["piece"], owner_key=order["batch_id"])
                if not done.done():
                    done.set_result(item)
                return
            key = (h, cli.label)
            with self.lock:
                self.ready[key].append((order, item, done))
                if key not in self.running:
                    self.running.add(key)
                    self.feeders.submit(self._drain, cli, h, raw, port)
        except Exception as exc:
            self.broker.release(h, order["job"]["piece"], owner_key=order["batch_id"])
            if not done.done():
                done.set_exception(exc)

    def _record_aimd_locked(self, status, network, err_msg, now):
        rate_limited = bool(
            (network.get("http") or {}).get("429") or "HTTP 429" in err_msg
        )
        if rate_limited:
            old = self.target_workers
            self.target_workers = max(self.min_workers, int(old * 0.65))
            self.ramp_after = max(self.ramp_after, now + 90.0)
            self.clean_streak = 0
            if self.target_workers != old:
                return f"AIMD-BACKOFF workers={old}->{self.target_workers} reason=429"
            return None
        if status == "failed":
            self.clean_streak = 0
            self.recent_fails.append(now)
            while self.recent_fails and now - self.recent_fails[0] > 30.0:
                self.recent_fails.popleft()
            if len(self.recent_fails) >= 4 and now >= self.ramp_after:
                old = self.target_workers
                self.target_workers = max(self.min_workers, old - 4)
                self.ramp_after = now + 45.0
                self.recent_fails.clear()
                if self.target_workers != old:
                    return f"AIMD-BACKOFF workers={old}->{self.target_workers} reason=errors"
            return None
        if status == "verified" and network.get("read_bytes", 0) > 0:
            self.clean_streak += 1
            if (
                self.target_workers < flow.MAX_REQUESTS
                and now >= self.ramp_after
                and self.clean_streak >= 12
            ):
                old = self.target_workers
                self.target_workers = min(flow.MAX_REQUESTS, old + 2)
                self.clean_streak = 0
                self.ramp_after = now + 20.0
                return f"AIMD-RAMP workers={old}->{self.target_workers}"
        return None

    def _pump_dav(self):
        to_skip = []
        to_run = []
        with self.lock:
            while self.dispatched_dav < self.target_workers and self.rr_keys:
                picked = None
                ordered_keys = sorted(
                    list(self.rr_keys),
                    key=lambda k: self.key_priority.get(k, 1),
                )
                for key in ordered_keys:
                    q = self.pending_dav.get(key)
                    if not q:
                        if key in self.rr_keys:
                            self.rr_keys.remove(key)
                        self.pending_dav.pop(key, None)
                        continue
                    while q and not self._allowed_locked(key, q[0][2]["job"]["piece"]):
                        to_skip.append(q.popleft())
                    if not q:
                        if key in self.rr_keys:
                            self.rr_keys.remove(key)
                        self.pending_dav.pop(key, None)
                        continue
                    chosen_idx = None
                    for idx, entry in enumerate(q):
                        if all(
                            self.file_inflight[fk] < self.per_file_limit
                            for fk in entry[8]
                        ):
                            chosen_idx = idx
                            break
                    if chosen_idx is None:
                        continue
                    if chosen_idx == 0:
                        picked = q.popleft()
                    else:
                        picked = q[chosen_idx]
                        del q[chosen_idx]
                    if key in self.rr_keys:
                        self.rr_keys.remove(key)
                    if q:
                        self.rr_keys.append(key)
                    else:
                        self.pending_dav.pop(key, None)
                    self.dispatched_dav += 1
                    for fk in picked[8]:
                        self.file_inflight[fk] += 1
                    to_run.append(picked)
                    break
                if picked is None:
                    break
        if to_skip:
            empty = dict(status="skipped", network=dict(read_bytes=0, uncertain_bytes=0))
            for entry in to_skip:
                _, h, order, _, _, _, _, done, _ = entry
                self.broker.release(h, order["job"]["piece"], owner_key=order["batch_id"])
                if not done.done():
                    done.set_result(dict(empty))
        for cli, h, order, auth, remote, raw, port, done, fkeys in to_run:
            try:
                task = self.dav.submit(
                    self._fetch, cli, h, order, auth, remote, fkeys, True
                )
                task.add_done_callback(
                    lambda fut, cli=cli, h=h, order=order, raw=raw, port=port, done=done: self._on_fetch_done(
                        fut, cli, h, order, raw, port, done
                    )
                )
            except RuntimeError:
                with self.lock:
                    self.dispatched_dav = max(0, self.dispatched_dav - 1)
                    for fk in fkeys:
                        self.file_inflight[fk] = max(0, self.file_inflight[fk] - 1)
                        if not self.file_inflight[fk]:
                            self.file_inflight.pop(fk, None)
                self.broker.release(h, order["job"]["piece"], owner_key=order["batch_id"])
                if not done.done():
                    done.set_result(
                        dict(status="skipped", network=dict(read_bytes=0, uncertain_bytes=0))
                    )

    def submit(self, cli, h, order, auth, remote, raw, port, priority=1):
        done = Future()
        if order.get("cache_only") or bd.enabled(order):
            pool = self.cache_pool if order.get("cache_only") else self.books
            task = pool.submit(self._fetch, cli, h, order, auth, remote, (), False)
            task.add_done_callback(
                lambda fut: self._on_fetch_done(fut, cli, h, order, raw, port, done)
            )
            return done
        key = (h, cli.label)
        fkeys = _job_files(remote, order)
        with self.lock:
            self.pending_dav[key].append(
                (cli, h, order, auth, remote, raw, port, done, fkeys)
            )
            self.key_priority[key] = priority
            if key not in self.rr_keys:
                self.rr_keys.append(key)
        self._pump_dav()
        return done

    def _fetch(self, cli, h, order, auth, remote, fkeys=(), counted_dav=False):
        m = cli.label
        key = (h, m)
        j = order["job"]
        i = j["piece"]
        empty = dict(status="skipped", network=dict(read_bytes=0, uncertain_bytes=0))
        is_cache = bool(order.get("cache_only"))
        is_book = bd.enabled(order) and not is_cache
        busy_counted = False
        try:
            if not self.allowed(key, i):
                return empty
            # Last-moment BT race and evidence check, including work that waited in the pool.
            piece_state = cli.get_json("/api/v2/torrents/pieceStates?hash=" + h)[i]
            if piece_state == 2 or (piece_state != 0 and not order.get("allow_partial")):
                return empty
            meter = delivery.meter_for(h, m, order)
            root = delivery.folder(h, m)
            if not self.allowed(key, i):
                return empty
            with self.lock:
                if not is_cache and not is_book:
                    self.busy += 1
                    busy_counted = True
                slots = self.busy
                target = self.target_workers
            if is_book:
                self.log(f"BD-SLOT {m} {h[:10]} piece={i}")
            else:
                self.log(
                    f"SLOT {m} {h[:10]} piece={i} workers={slots}/{target} cache={is_cache}"
                )
            stats = ps.PullStats()
            status = "verified"
            err_msg = ""
            try:
                if is_book:
                    cfg = bd.settings()
                    if (remote != j.get("source_dir", bd.remote_dir_for(h, cfg))
                            or not bd.approved(h, remote, cfg) or j.get("book_limit", -1) < 0):
                        raise ValueError("invalid book order")
                    names = {bd.book(part) for part in j["parts"]}
                    token = order["batch_id"]
                    if not self.broker.claim_books(h, names, token):
                        return empty
                    try:
                        self.reader.fetch(h, j, root, meter, lambda: self.allowed(key, i),
                                          remote_dir=remote, book_files=order.get("book_files"))
                    finally:
                        self.broker.release_books(h, names, token)
                else:
                    delivery.fetch_piece(j, root, is_cache, auth, remote, stats, meter)
            except Exception as exc:
                status = "failed"
                err_msg = str(exc)
                self.log(f"FETCH {m} {h[:10]} piece={i} {type(exc).__name__}")
            if meter.broken:
                raise RuntimeError("meter failed")
            network = stats.summary(
                j["length"] if status == "verified" and meter.pulled else 0
            )
            network.update(
                read_bytes=meter.pulled,
                uncertain_bytes=meter.uncertain,
                dav_seconds=network["wall_s"],
                workers_at_start=slots,
            )
            if counted_dav:
                aimd_msg = None
                with self.lock:
                    aimd_msg = self._record_aimd_locked(
                        status, network, err_msg, time.monotonic()
                    )
                if aimd_msg:
                    self.log(aimd_msg)
            return dict(network=network, status=status)
        finally:
            if busy_counted:
                with self.lock:
                    self.busy -= 1
            if counted_dav:
                with self.lock:
                    self.dispatched_dav = max(0, self.dispatched_dav - 1)
                    for fk in fkeys:
                        self.file_inflight[fk] = max(0, self.file_inflight[fk] - 1)
                        if not self.file_inflight[fk]:
                            self.file_inflight.pop(fk, None)
                self._pump_dav()
    def _drain(self, cli, h, raw, port):
        key = h, cli.label
        while True:
            with self.lock:
                if not self.ready[key]:
                    del self.ready[key]
                    self.running.remove(key)
                    return
                group = list(self.ready[key])
                self.ready[key].clear()
            result = hot.FeedResult()
            baseline = {}
            stamp = None
            try:
                root = delivery.folder(h, cli.label)
                states = cli.get_json("/api/v2/torrents/pieceStates?hash=" + h)
                peers_map = cli.peers(h)
                waiters = [
                    (ip, p["progress"])
                    for p in peers_map.values()
                    if (ip := policy.peer_ip(p))
                    and policy.legitimate(p)
                    and 0.01 <= p["progress"] < 1
                ]
                cluster_ips = set()
                if waiters:
                    min_gap = min(1 - prog for _, prog in waiters)
                    cluster_ips = {
                        ip for ip, prog in waiters if 1 - prog <= min_gap * 1.15 + 0.002
                    }
                targets = {
                    ip for order, _, _ in group for ip in order["leaders"]
                } | cluster_ips
                baseline = {
                    k: (ip, p.get("uploaded", 0))
                    for k, p in peers_map.items()
                    if (ip := policy.peer_ip(p)) in targets
                    and policy.legitimate(p)
                    and 0.01 <= p["progress"] < 1
                }
                jobs = [
                    o["job"]
                    for o, _, _ in group
                    if (
                        states[o["job"]["piece"]] == 0
                        or (states[o["job"]["piece"]] == 1 and o.get("allow_partial"))
                    )
                    and (not bd.enabled(o) or (
                        self.allowed(key, o['job']['piece'])
                        and any(ip in o['leaders'] for ip, _ in waiters)
                    ))
                ]
                partial_ids = {
                    o["job"]["piece"]
                    for o, _, _ in group
                    if states[o["job"]["piece"]] == 1 and o.get("allow_partial")
                }
                if jobs:
                    stamp = time.time()
                    feed_timeout = max(20, min(90, 4 * len(jobs) + 12))
                    feed_kwargs = dict(timeout=feed_timeout, receiver_port=port)
                    if partial_ids:
                        feed_kwargs["partial_ids"] = partial_ids
                    result = hot.feed(
                        cli, h, raw, jobs, root, root, **feed_kwargs
                    )
                    self.log(
                        f"HOT {cli.label} {h[:10]} offered={[j['piece'] for j in jobs]} qB={list(result)} served={result.served_ids} elapsed={time.time() - stamp:.2f}s"
                    )
                    if not result:
                        try:
                            fs = cli.files(h)
                            wanted = [f["index"] for f in fs if f["priority"] > 0]
                            expected = sum(int(f["size"]) for f in fs if f["priority"] > 0)
                            live_sz = int(cli.torrents().get(h, {}).get("size", 0) or 0)
                            if wanted and expected > 16 * flow.MIB and live_sz < expected * 0.98:
                                self.log(
                                    f"PRIO-REPAIR {cli.label} {h[:10]} total_wanted={live_sz / 1073741824:.2f}G < expected={expected / 1073741824:.2f}G; toggling 6->1"
                                )
                                cli.set_file_prio(h, wanted, 6)
                                time.sleep(0.3)
                                cli.set_file_prio(h, wanted, 1)
                        except Exception:
                            pass
            except Exception as exc:
                self.log(f"HOT {cli.label} {h[:10]} {type(exc).__name__}")
            for order, item, done in group:
                i = order["job"]["piece"]
                item.update(
                    ts=stamp,
                    baseline=dict(baseline),
                    accepted=i in result,
                    served=i in result.served_ids,
                )
                done.set_result(item)


def settle(a, m, order, result, now):
    """Commit one finished piece. Do not reset a sibling's feedback window."""
    state = a["flows"][m]
    job = order["job"]
    i = job["piece"]
    stats = result["network"]
    paid = stats["read_bytes"] + stats["uncertain_bytes"]
    state["debt"] = state.get("debt", 0) + paid
    if result["status"] == "skipped":
        return
    a.setdefault("last_network", {})[m] = stats
    ok = (
        result["status"] == "verified"
        and result.get("accepted")
        and result.get("served")
    )
    state.update(
        verified=[i] if result["status"] == "verified" else [],
        accepted=[i] if result.get("accepted") else [],
        served=[i] if ok else [],
    )
    if now - state.get("last_offer", 0) > 3 * flow.WINDOW:
        cutoff = now - 2 * flow.WINDOW
        state["costs"] = [r for r in state.get("costs", []) if r[0] >= cutoff]
    if paid:
        state.setdefault("costs", []).append([now, paid])
    if not ok:
        if order["cache_only"] or result["status"] == "verified":
            state.setdefault("cache_retries", {})[str(i)] = now + 15
        else:
            state.setdefault("cooling", {})[str(i)] = now + 20
        return
    a["reintroduced_ids"] = sorted(set(a.get("reintroduced_ids", [])) | {i})
    state.pop("blocked", None)
    state.pop("retry_after", None)
    state.pop("raw_baseline", None)
    state.pop("baseline", None)
    state["injected"] = state.get("injected", 0) + job["length"]
    state["last_injected"] = job["length"]
    if not state.get("links") or now - state.get("feedback_ts", 0) > flow.WINDOW:
        state["feedback_ts"] = result["ts"]
    state["last_offer"] = now
    # A cached retry is already in debt; use its nominal length only if the
    # original purchase has left the measurement window, never bill it twice.
    if not paid and not state.get("costs"):
        state["costs"] = [[now, job["length"]]]
    for k, (ip, base) in result["baseline"].items():
        links = state.setdefault("links", {})
        old = links.get(k)
        if old and old[0] == ip:
            base = max(old[1], base)  # accumulate once, never rewind an already-credited counter
        links[k] = [ip, base, now]
    cost = sum(v for _, v in state.get("costs", ()))
    if cost:
        ret_floor = state["costs"][0][0] - 5
        state["last_cost"] = cost
        state["response_bytes"] = sum(
            v for ts, v in state.get("returns", ()) if ts >= ret_floor
        )
        state["eta"] = state["response_bytes"] / cost


LINK_IDLE_TTL = 300


def uptake(state, peers, now, cheaters=()):
    if "links" not in state and state.get("raw_baseline"):
        delivery.uptake(state, peers, now)
        return
    links = state.setdefault("links", {})
    flagged = set(cheaters) if cheaters else set()
    delta = 0
    seen = set()
    for k, p in peers.items():
        ip = policy.peer_ip(p)
        if not ip or ip in flagged or not policy.legitimate(p):
            links.pop(k, None)
            continue
        prog = float(p.get("progress", 0))
        count = int(p.get("uploaded", 0))
        old = links.get(k)
        if old and old[0] == ip:
            seen.add(k)
            if count >= old[1]:
                delta += count - old[1]
            # Always advance or re-baseline; never credit a counter reset.
            if prog >= 1:
                del links[k]
            else:
                links[k] = [ip, count, now]
        elif 0.01 <= prog < 1:
            # New legitimate waiter: record baseline only (never credit pre-existing bytes).
            seen.add(k)
            links[k] = [ip, count, now]
    for k, entry in list(links.items()):
        if k in seen:
            continue
        ip = entry[0]
        last_seen = entry[2] if len(entry) >= 3 else 0
        if ip in flagged or now - last_seen > LINK_IDLE_TTL:
            del links[k]
    state["debt"] = max(0, state.get("debt", 0) - delta)
    if delta:
        state.setdefault("returns", []).append([now, delta])
    first_ts = state.get("uptake_first_ts")
    if first_ts is None or now < first_ts:
        state["uptake_first_ts"] = now
        state["uptake_span"] = 0.0
    else:
        state["uptake_span"] = now - first_ts
    costs = state.get("costs", [])
    if len(costs) > 1 and now - costs[0][0] > 3 * flow.WINDOW:
        cutoff = now - 2 * flow.WINDOW
        costs = [r for r in costs if r[0] >= cutoff]
        state["costs"] = costs
    if costs:
        floor = min(costs[0][0] - 5, now - flow.WINDOW)
        state["returns"] = [r for r in state.get("returns", []) if r[0] >= floor]
        if (
            delta
            or links
            or now - state.get("last_offer", 0) <= flow.WINDOW
        ):
            cost = sum(v for _, v in costs)
            ret_floor = costs[0][0] - 5
            resp = sum(v for ts, v in state["returns"] if ts >= ret_floor)
            state["last_cost"] = cost
            state["response_bytes"] = resp
            state["eta"] = resp / cost
    else:
        state["returns"] = [
            r for r in state.get("returns", []) if now - r[0] <= flow.WINDOW
        ]
    recent = sum(v for ts, v in state.get("returns", ()) if now - ts <= flow.WINDOW)
    state["consume_bps"] = recent / flow.WINDOW
