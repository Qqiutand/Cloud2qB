"""Single-daemon, thread-safe persistent leases and whole-book marginal planning."""

import json
import math
import re
import threading
import time
from pathlib import Path

import relay_baidu as bd

DEFAULT_UTILITY_THRESHOLD = 0.25


class ClaimStore:
    """A lease belongs to one order, not just a cloud. Persist under the same lock."""

    def __init__(self, path, clock=time.time):
        self.path = Path(path)
        self.clock = clock
        self.lock = threading.RLock()
        self.claims = {}
        self.books = {}
        self.load()

    def load(self):
        with self.lock:
            try:
                raw = json.loads(self.path.read_text())
            except (OSError, ValueError):
                return
            if not isinstance(raw, dict):
                return
            for kind, dest in (("claims", self.claims), ("books", self.books)):
                dest.clear()
                rows = raw.get(kind)
                if not isinstance(rows, dict):
                    continue
                for key, rec in rows.items():
                    try:
                        h, token = key.split(":", 1)
                        expires = float(rec["expires"])
                        source = rec["source"]
                    except (ValueError, KeyError, TypeError, OverflowError):
                        continue
                    if not (
                        bd.policy.valid_hash(h)
                        and math.isfinite(expires)
                        and expires > self.clock()
                        and source in (bd.SOURCE, "pikpak")
                    ):
                        continue
                    if kind == "claims":
                        if not re.fullmatch(r"[0-9]{1,12}", token):
                            continue
                        token = int(token)
                    elif not re.fullmatch("[a-f0-9]{32}", token):
                        continue
                    dest[h, token] = dict(
                        source=source, expires=expires, owner=rec.get("owner", "")
                    )

    def save(self):
        with self.lock:
            self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            data = {"version": 2}
            now = self.clock()
            for kind, rows in (("claims", self.claims), ("books", self.books)):
                for key in [k for k, v in rows.items() if v["expires"] <= now]:
                    del rows[key]
                data[kind] = {f"{h}:{i}": rec for (h, i), rec in rows.items()}
            bd.history.atomic(self.path, json.dumps(data, sort_keys=True).encode())

    def _claim(self, rows, keys, source, now, ttl, owner):
        with self.lock:
            now = self.clock() if now is None else now
            if any(k in rows and rows[k]["expires"] > now for k in keys):
                return False
            previous = rows.copy()
            for k in keys:
                rows[k] = dict(source=source, expires=now + ttl, owner=owner)
            try:
                self.save()
            except Exception:
                rows.clear()
                rows.update(previous)
                raise
            return True

    def claim(self, h, piece, source, now=None, owner_key=""):
        return self._claim(self.claims, [(h, int(piece))], source, now, 600, owner_key)

    def owner(self, h, piece):
        with self.lock:
            rec = self.claims.get((h, int(piece)))
            return rec["source"] if rec and rec["expires"] > self.clock() else None

    def claim_books(self, h, names, owner_key, source=bd.SOURCE, now=None):
        keys = {(h, name) for name in names}
        return self._claim(self.books, keys, source, now, 900, owner_key)

    def claim_book(self, h, md5, source=bd.SOURCE, now=None):
        return self.claim_books(h, [md5], "", source, now)

    def _release(self, rows, keys, source=None, owner=None):
        with self.lock:
            changed = False
            for k in keys:
                rec = rows.get(k)
                if (
                    rec
                    and (source is None or source == rec["source"])
                    and (owner is None or owner == rec["owner"])
                ):
                    del rows[k]
                    changed = True
            if changed:
                self.save()

    def release(self, h, piece, source=None, owner_key=None):
        self._release(self.claims, [(h, int(piece))], source, owner_key)

    def release_books(self, h, names, owner_key):
        self._release(self.books, [(h, name) for name in names], owner=owner_key)

    def release_book(self, h, md5):
        self._release(self.books, [(h, md5)])

    def release_torrent(self, h):
        with self.lock:
            for rows in (self.claims, self.books):
                self._release(rows, [k for k in rows if k[0] == h])


def prefer_ready(targets, states, availability, files, book_indexes):
    """Stable tiebreak only: never move a common piece ahead of a rarer one."""
    indexes = set(book_indexes)
    ready = set()
    for f in files:
        if f.get("index") in indexes and "piece_range" in f:
            lo, hi = f["piece_range"]
            ready.update(range(max(0, lo), min(len(states), hi + 1)))
    if not ready:
        return targets
    return sorted(targets, key=lambda i: (states[i] != 0, availability[i], i not in ready))


def split_dual_cloud(
    jobs,
    books,
    *,
    exclusive_baidu=False,
    top_prog=0.0,
    utility_threshold=DEFAULT_UTILITY_THRESHOLD,
    bd_quota=0,
    pp_quota=0,
    bd_cache_max=bd.CACHE_MAX,
    task=None,
    states=(),
    pending=(),
    in_flight=(),
    lease_owner=None,
    cached_bytes=None,
    available=None,
    shared_quota=None,
):
    """Score complete sets of books. The serial reader must consume jobs in this order.

    Only the first consumer reserves each full GET. Later consumers are cache-only
    for that book; a miss must be replanned, never downloaded on borrowed budget.
    Without a task this is a planning-only call, not a directory authorization.
    """
    excluded = set(pending) | set(in_flight)
    cached_bytes = cached_bytes or {}
    paid = {k for k, size in books.items() if cached_bytes.get(k) == size}
    remaining = {}
    candidates = {}
    for job in jobs:
        i = job["piece"]
        if i in excluded or i in remaining or (0 <= i < len(states) and states[i] == 2):
            continue
        if available is not None and not available(i, job):
            continue
        remaining[i] = job
        if not exclusive_baidu and top_prog >= 0.95:
            continue
        try:
            if not 0 < bd.cost(job, books) <= bd_cache_max:
                continue
            names = frozenset(bd.book(p) for p in job["parts"])
        except ValueError:
            continue
        source = (
            bd.resolve_source(job, task, books)
            if task is not None
            else (None, {n: n for n in names})
        )
        if source is not None:
            candidates[i] = (names, source)

    if shared_quota is not None:
        bd_quota = min(shared_quota, bd_quota)
    selected = []
    while candidates:
        groups = {}
        for i, (names, _) in candidates.items():
            groups.setdefault(names - paid, []).append(i)
        ranked = []
        for needed, members in groups.items():
            cost = sum(books[n] for n in needed)
            if cost > bd_quota:
                continue
            value = sum(remaining[i]["length"] for i in members)
            density = value / max(1, cost)
            if exclusive_baidu or density >= utility_threshold:
                ranked.append((density, -cost, members))
        if not ranked:
            break
        members = max(ranked, key=lambda r: r[:2])[2]
        for i in members:
            names, (remote, files) = candidates.pop(i)
            job = remaining[i]
            if lease_owner is not None and not lease_owner(job, bd.SOURCE):
                continue
            cost = sum(books[n] for n in names - paid)
            out = dict(job, book_limit=cost, book_files=files)
            if remote:
                out["source_dir"] = remote
            selected.append(out)
            paid.update(names)
            bd_quota -= cost
            del remaining[i]
    pp = []
    if shared_quota is not None:
        pp_quota = min(pp_quota, shared_quota - sum(j["book_limit"] for j in selected))
    if not exclusive_baidu:
        for job in remaining.values():
            if job["length"] <= pp_quota and (lease_owner is None or lease_owner(job, "pikpak")):
                pp.append(job)
                pp_quota -= job["length"]
    return selected, pp
