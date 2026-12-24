"""Shared DAV slots and independent qB delivery. Only the daemon writes relay_state."""

from collections import defaultdict, deque
from concurrent.futures import Future, ThreadPoolExecutor
from threading import Lock
import os
import time

import pikpak_supplement as ps
import relay_delivery as delivery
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
        token = os.urandom(16).hex()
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


class Dispatcher:
    """The executor's queue is pre-reserved, not a second unmetered wishlist.

    A DAV thread goes straight to the next authorized piece. One feeder per
    torrent drains ready pieces, never waiting for a slower DAV future.
    """

    def __init__(self, log):
        self.log = log
        self.dav = ThreadPoolExecutor(
            max_workers=flow.MAX_REQUESTS, thread_name_prefix="relay-dav"
        )
        self.cache_pool = ThreadPoolExecutor(
            max_workers=4, thread_name_prefix="relay-cache"
        )
        self.feeders = ThreadPoolExecutor(
            max_workers=8, thread_name_prefix="relay-feed"
        )
        self.lock = Lock()
        self.ready = defaultdict(deque)
        self.running = set()
        self.grants = {}
        self.busy = 0

    def authorize(self, key, targets, now):
        with self.lock:
            if targets:
                self.grants[key] = (now + getattr(flow, "GRANT_TTL", 180), set(targets))
            else:
                self.grants.pop(key, None)

    def allowed(self, key, i):
        with self.lock:
            expires, ids = self.grants.get(key, (0, ()))
            return time.time() <= expires and i in ids

    def submit(self, cli, h, order, auth, remote, raw, port):
        done = Future()
        pool = self.cache_pool if order.get("cache_only") else self.dav
        task = pool.submit(self._fetch, cli, h, order, auth, remote)

        def completed(future):
            try:
                item = future.result()
                if item["status"] != "verified":
                    done.set_result(item)
                    return
                key = (h, cli.label)
                with self.lock:
                    self.ready[key].append((order, item, done))
                    if key not in self.running:
                        self.running.add(key)
                        self.feeders.submit(self._drain, cli, h, raw, port)
            except Exception as exc:
                done.set_exception(exc)

        task.add_done_callback(completed)
        return done

    def _fetch(self, cli, h, order, auth, remote):
        m = cli.label
        key = (h, m)
        j = order["job"]
        i = j["piece"]
        empty = dict(status="skipped", network=dict(read_bytes=0, uncertain_bytes=0))
        if not self.allowed(key, i):
            return empty
        # Last-moment BT race and evidence check, including work that waited in the pool.
        if cli.get_json("/api/v2/torrents/pieceStates?hash=" + h)[i] != 0:
            return empty
        meter = delivery.meter_for(h, m, order)
        root = delivery.folder(h, m)
        if not self.allowed(key, i):
            return empty
        is_cache = bool(order.get("cache_only"))
        with self.lock:
            if not is_cache:
                self.busy += 1
            slots = self.busy
        try:
            self.log(
                f"SLOT {m} {h[:10]} piece={i} workers={slots}/{flow.MAX_REQUESTS} cache={is_cache}"
            )
            stats = ps.PullStats()
            status = "verified"
            try:
                delivery.fetch_piece(
                    j, root, is_cache, auth, remote, stats, meter
                )
            except Exception as exc:
                status = "failed"
                self.log(f"RANGE {m} {h[:10]} piece={i} {type(exc).__name__}: {str(exc)[:60]}")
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
            return dict(network=network, status=status)
        finally:
            if not is_cache:
                with self.lock:
                    self.busy -= 1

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
                    if states[o["job"]["piece"]] == 0
                ]
                if jobs:
                    stamp = time.time()
                    feed_timeout = max(20, min(90, 4 * len(jobs) + 12))
                    result = hot.feed(
                        cli, h, raw, jobs, root, root, timeout=feed_timeout, receiver_port=port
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
    if not state.get("links") and now - state.get("last_offer", 0) > flow.WINDOW:
        state["costs"] = []
        state["returns"] = []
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
        if old and old[0] == ip and old[2] >= (result["ts"] or 0):
            base = old[1]  # accumulate once, not once per overlapping piece
        links[k] = [ip, base, now + flow.WINDOW]
    cost = sum(v for _, v in state.get("costs", ()))
    if cost:
        state["last_cost"] = cost
        state["response_bytes"] = sum(v for _, v in state.get("returns", ()))
        state["eta"] = state["response_bytes"] / cost


def uptake(state, peers, now):
    if "links" not in state:
        delivery.uptake(state, peers, now)
        return
    delta = 0
    for k, (ip, base, expiry) in list(state["links"].items()):
        p = peers.get(k)
        if now > expiry or not p or policy.peer_ip(p) != ip or not policy.legitimate(p):
            del state["links"][k]
            continue
        count = p.get("uploaded", 0)
        if count < base:
            del state["links"][k]
            continue
        delta += count - base
        state["links"][k][1] = count
    state["debt"] = max(0, state.get("debt", 0) - delta)
    if delta:
        state.setdefault("returns", []).append([now, delta])
    costs = state.get("costs", [])
    if len(costs) > 1 and now - costs[0][0] > 3 * flow.WINDOW:
        cutoff = now - 2 * flow.WINDOW
        costs = [r for r in costs if r[0] >= cutoff]
        state["costs"] = costs
    if costs:
        floor = costs[0][0] - 5
        state["returns"] = [r for r in state.get("returns", []) if r[0] >= floor]
        if (
            delta
            or state.get("links")
            or now - state.get("last_offer", 0) <= flow.WINDOW
        ):
            cost = sum(v for _, v in costs)
            state["last_cost"] = cost
            state["response_bytes"] = sum(v for _, v in state["returns"])
            state["eta"] = state["response_bytes"] / cost
