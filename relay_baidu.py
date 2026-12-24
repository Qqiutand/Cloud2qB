"""Whole-book source for explicitly authorized OpenList folders.

No account cookies, Range, remote deletion or qB data-directory access.
Only the scheduler can submit a piece. The same serial reader serves both hosts.
"""

import hashlib
import json
import os
import random
import re
import stat
import time
import urllib.request
import xml.etree.ElementTree as ET
from urllib.parse import quote, unquote, urlsplit
from threading import Lock
from collections import OrderedDict
from pathlib import Path
from urllib.error import HTTPError

import cloud2qb_config as config
import pikpak_supplement as ps
import relay_history as history
import relay_policy as policy

CONFIG = Path(
    os.environ.get("CLOUD2QB_OPENLIST_CONFIG") or config.XDG / "qBittorrent/openlist_webdav.json"
).expanduser()
DAV = "http://127.0.0.1:5244/dav"
ROOT = "/Baidu/deadseed_rescue/"
SOURCE = "baidu_webdav"
BOOK_MAX = 40_000_000
CACHE_MAX = 128 * policy.MIB


def enabled(task):
    return task.get("cloud_source") == SOURCE


def has_baidu(task):
    return enabled(task) or bool(task.get("bd_remote_dir") and task.get("books"))


def _safe_baidu_path(value, *, trailing_slash=False):
    if (
        not isinstance(value, str)
        or not value.startswith("/Baidu/")
        or any(ch in value for ch in ("%", "?", "#", "\\", "\r", "\n", "\x00"))
    ):
        raise ValueError("invalid Baidu WebDAV path")
    parts = [p for p in value.split("/") if p]
    if len(parts) < 2 or parts[0] != "Baidu" or any(p in (".", "..") for p in parts):
        raise ValueError("invalid Baidu WebDAV path")
    clean = "/" + "/".join(parts)
    return clean + "/" if trailing_slash else clean


def root_dir(cfg=None):
    if cfg and "root" in cfg:
        return _safe_baidu_path(cfg["root"], trailing_slash=True)
    return ROOT


def authorized_hashes(cfg):
    hashes = set(cfg.get("allowed_hashes", ()))
    folders = cfg.get("folders") or {}
    if isinstance(folders, dict):
        hashes.update(folders.keys())
    return hashes


def remote_dir_for(h, cfg=None):
    folders = (cfg or {}).get("folders") or {}
    if isinstance(folders, dict) and h in folders:
        return _safe_baidu_path(folders[h], trailing_slash=False)
    return root_dir(cfg) + h


def settings():
    try:
        fd = os.open(CONFIG, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return {}
    with os.fdopen(fd, "rb") as f:
        s = os.fstat(fd)
        if (
            not stat.S_ISREG(s.st_mode)
            or stat.S_IMODE(s.st_mode) != 0o600
            or s.st_uid != os.getuid()
            or s.st_size > 65536
        ):
            raise PermissionError("expected an owner-only 0600 WebDAV configuration")
        cfg = json.load(f)
    if not isinstance(cfg, dict):
        raise ValueError("invalid OpenList configuration")
    if cfg.get("enabled") is not True:
        return {}
    hashes = cfg.get("allowed_hashes", [])
    folders = cfg.get("folders", {})
    if (
        not isinstance(hashes, list)
        or not isinstance(folders, dict)
        or not isinstance(cfg.get("source_dirs", []), list)
        or any(
            type(cfg.get(k, False)) is not bool for k in ("auto_mkdir", "auto_sync", "auto_capture")
        )
        or cfg.get("auto_rapid_active", False) is not False
        or cfg.get("auto_move", False) is not False
        or not isinstance(cfg.get("torrent_files", {}), dict)
        or not all(
            h in hashes and isinstance(v, str) and Path(v).is_absolute() and v.endswith(".torrent")
            for h, v in cfg.get("torrent_files", {}).items()
        )
        or not isinstance(cfg.get("auto_sync_seconds", 120), (int, float))
        or not 15 <= cfg.get("auto_sync_seconds", 120) <= 3600
        or not all(isinstance(h, str) and policy.valid_hash(h) for h in hashes)
        or not all(policy.valid_hash(h) for h in folders)
        or not all(isinstance(cfg.get(k), str) and cfg[k] for k in ("username", "password"))
        or ":" in cfg["username"]
    ):
        raise ValueError("invalid OpenList reader configuration")
    if "root" in cfg:
        _safe_baidu_path(cfg["root"], trailing_slash=True)
    if folders:
        cfg["folders"] = {h: _safe_baidu_path(path) for h, path in folders.items()}
    if "source_dirs" in cfg:
        cfg["source_dirs"] = list(dict.fromkeys(_safe_baidu_path(p) for p in cfg["source_dirs"]))
    if cfg.get("auto_capture") and not cfg.get("auto_sync"):
        raise ValueError("auto_capture requires auto_sync")
    if cfg.get("auto_mkdir") or cfg.get("auto_capture"):
        if not cfg.get("root"):
            raise ValueError("auto_mkdir requires explicit root")
        if len(authorized_hashes(cfg)) > 100:
            raise ValueError("auto_mkdir whitelist limit exceeded")
    return cfg


def permitted(h, row, cfg):
    return (
        policy.valid_hash(h)
        and h in authorized_hashes(cfg)
        and h not in config.PROTECTED_HASHES
        and not policy.forbidden(row)
        and row.get("category") != "meta_index"
        and not row.get("pinned")
        and "PINNED" not in str(row.get("tags", "")).upper()
    )


def validate(task):
    h = task["btih"]
    cfg = settings()
    if (
        not enabled(task)
        or not permitted(h, task, cfg)
        or task["remote_dir"] != remote_dir_for(h, cfg)
        or task.get("webseed_registered")
    ):
        raise PermissionError("unapproved OpenList task")
    return cfg


def validate_dual(task):
    h = task["btih"]
    cfg = settings()
    remote = task.get("bd_remote_dir")
    if not remote or not permitted(h, task, cfg) or remote != remote_dir_for(h, cfg):
        raise PermissionError("unapproved dual-cloud OpenList task")
    return cfg


def direct_method(method, url, cfg, timeout=20):
    req = urllib.request.Request(
        url,
        headers={
            "Authorization": ps.make_auth_header(cfg["username"], cfg["password"]),
            "Content-Type": "application/json",
        },
        method=method,
    )
    try:
        return direct().open(req, timeout=timeout)
    except HTTPError as exc:
        exc.close()
        raise


def mkdir(path, cfg):
    """Create ONE exact root/<valid whitelisted BTIH> directory under /Baidu (never arbitrary paths)."""
    if cfg.get("auto_mkdir") is not True or not cfg.get("root"):
        raise PermissionError("auto_mkdir is disabled")
    clean = _safe_baidu_path(path)
    h = Path(clean).name
    if (
        not policy.valid_hash(h)
        or h not in cfg.get("allowed_hashes", ())
        or not permitted(h, {}, cfg)
        or clean != remote_dir_for(h, cfg)
        or clean != root_dir(cfg) + h
        or Path(clean).parent != Path(root_dir(cfg).rstrip("/"))
    ):
        raise ValueError("refusing to create non-whitelisted directory")
    resp = direct_method("MKCOL", DAV + quote(clean), cfg)
    with resp:
        if resp.status not in (200, 201, 204, 405):
            raise OSError(f"MKCOL unexpected status {resp.status}")
    return clean


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def direct():
    return urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())


def book(part):
    # Only the digest, never a qB path, enters an HTTP request.
    name = Path(part["name"]).stem.lower()
    if not re.fullmatch("[a-f0-9]{32}", name) or not 0 < part["size"] <= BOOK_MAX:
        raise ValueError("not a supported book")
    return name


def refresh_openlist_dir(remote, cfg):
    """Invalidate only an authorized OpenList directory, never a caller-supplied URL."""
    clean = _safe_baidu_path(remote)
    allowed = {remote_dir_for(h, cfg) for h in authorized_hashes(cfg) if permitted(h, {}, cfg)}
    if not allowed or clean not in (
        allowed | set(cfg.get("source_dirs", ())) | {root_dir(cfg).rstrip("/")}
    ):
        raise PermissionError("unauthorized directory refresh")
    opener = direct()
    origin = DAV.removesuffix("/dav")

    def post(endpoint, body, token=None):
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = token
        request = urllib.request.Request(
            origin + endpoint, data=json.dumps(body).encode(), headers=headers
        )
        with opener.open(request, timeout=10) as response:
            payload = json.loads(response.read(1024 * 1024))
        if not isinstance(payload, dict) or payload.get("code") != 200:
            return {}
        return payload

    try:
        login = post("/api/auth/login", {k: cfg[k] for k in ("username", "password")})
        token = (login.get("data") or {}).get("token")
        if not isinstance(token, str) or not token:
            return False
        return bool(
            post("/api/fs/list", {"path": clean, "refresh": True, "page": 1, "per_page": 1}, token)
        )
    except (OSError, ValueError, AttributeError):
        return False


def listing(cfg, remote):
    """One bounded, depth-one request. Callers construct paths, never follow hrefs."""
    req = urllib.request.Request(
        DAV + quote(remote) + "/",
        method="PROPFIND",
        headers={
            "Depth": "1",
            "Authorization": ps.make_auth_header(cfg["username"], cfg["password"]),
        },
    )
    with direct().open(req, timeout=8) as response:
        if response.status != 207:
            raise ValueError("expected WebDAV multistatus")
        raw = response.read(16 * policy.MIB + 1)
    if len(raw) > 16 * policy.MIB:
        raise ValueError("oversized directory")
    return ET.fromstring(raw).findall("{DAV:}response")


def available(cfg):
    """Do not enqueue a qB probe for a missing or unapproved source directory."""
    allowed = authorized_hashes(cfg)
    if not allowed:
        return set()
    root = root_dir(cfg)
    paths = set()
    if cfg.get("allowed_hashes"):
        for node in listing(cfg, root.rstrip("/")):
            path = unquote(urlsplit(node.findtext("{DAV:}href", "")).path).rstrip("/")
            if node.find(".//{DAV:}collection") is not None:
                paths.add(path)
    ready = {h for h in cfg.get("allowed_hashes", ()) if "/dav" + root + h in paths}
    for h, folder in (cfg.get("folders") or {}).items():
        clean = _safe_baidu_path(folder, trailing_slash=False)
        try:
            if listing(cfg, clean):
                ready.add(h)
        except (OSError, ValueError, ET.ParseError):
            continue
    return ready


def _safe_book_filename(filename):
    return bool(re.fullmatch(r"[a-f0-9]{32}(\.[a-z0-9]{1,8})?", filename.lower()))


def inventory(task, files, *, dual=False):
    cfg = validate_dual(task) if dual else validate(task)
    found = {}
    task.update(book_dirs={}, book_files={})
    for base in dict.fromkeys([remote_dir_for(task["btih"], cfg), *cfg.get("source_dirs", [])]):
        if not base:
            continue
        prefix = "/dav" + base + "/"
        sizes = {}
        by_stem = {}
        try:
            nodes = listing(cfg, base)
        except HTTPError as exc:
            if exc.code == 404:
                continue
            raise
        for node in nodes:
            path = unquote(urlsplit(node.findtext("{DAV:}href", "")).path)
            if node.find(".//{DAV:}collection") is not None or not path.startswith(prefix):
                continue
            rel = path[len(prefix) :]
            if not rel or "/" in rel:
                continue
            for prop in node.findall("{DAV:}propstat"):
                status = prop.findtext("{DAV:}status", "").split()
                length = prop.findtext("{DAV:}prop/{DAV:}getcontentlength", "")
                if len(status) > 1 and status[1] == "200" and length.isdecimal():
                    sz = int(length)
                    sizes[path] = sz
                    if _safe_book_filename(rel):
                        by_stem[(Path(rel).stem.lower(), sz)] = rel
        book_files = {}
        for f in files:
            try:
                name = book(f)
            except ValueError:
                continue
            if name in found:
                continue
            if sizes.get(prefix + name) == f["size"]:
                found[name] = f["size"]
                book_files[name] = name
            elif (name, f["size"]) in by_stem:
                found[name] = f["size"]
                book_files[name] = by_stem[(name, f["size"])]
        if book_files:
            task.setdefault("book_files", {}).update(book_files)
            task.setdefault("book_dirs", {}).update({name: base for name in book_files})
    return found


def attach_books(task, files, now=None):
    """Opportunistically attach read-only Baidu books to an active PikPak task for dual-cloud speedup."""
    if enabled(task):
        return bool(task.get("books"))
    now = time.time() if now is None else now
    if now < task.get("bd_probe_after", 0):
        return bool(task.get("books"))
    task["bd_probe_after"] = now + 120
    try:
        cfg = settings()
    except (OSError, PermissionError, ValueError):
        return False
    h = task["btih"]
    if not cfg or not permitted(h, task, cfg):
        return False
    if cfg.get("auto_sync"):
        return bool(task.get("books"))
    task["bd_remote_dir"] = remote_dir_for(h, cfg)
    try:
        books = inventory(task, files, dual=True)
    except (OSError, PermissionError, ValueError, ET.ParseError):
        clear_books(task)
        return False
    if not books:
        clear_books(task)
        return False
    task["books"] = books
    task["book_indexes"] = [
        f["index"]
        for f in files
        if Path(f["name"]).stem.lower() in books
        and books[Path(f["name"]).stem.lower()] == f["size"]
    ]
    return True


def cost(job, books):
    required = {}
    for part in job["parts"]:
        name = book(part)
        if (
            books.get(name) != part["size"]
            or not 0 <= part["offset"] < part["offset"] + part["length"] <= part["size"]
        ):
            raise ValueError("missing book or invalid offset")
        required[name] = part["size"]
    return sum(required.values())


def clear_books(task):
    for field in ("bd_remote_dir", "book_files", "book_dirs", "books", "book_indexes"):
        task.pop(field, None)
    if enabled(task):
        task.update(books={}, book_indexes=[])


def resolve_source(job, task, books=None):
    try:
        cost(job, task.get("books", books or {}))
        names = {book(part) for part in job["parts"]}
        bases = {task.get("book_dirs", {}).get(n) for n in names}
        if len(bases) != 1 or None in bases:
            return None
        base = _safe_baidu_path(bases.pop())
        files = {n: task.get("book_files", {}).get(n, n) for n in names}
        if any(not _safe_book_filename(f) or Path(f).stem.lower() != n for n, f in files.items()):
            return None
        return base, files
    except (ValueError, TypeError):
        return None


def approved(h, remote, cfg):
    return permitted(h, {}, cfg) and remote in (
        remote_dir_for(h, cfg),
        *cfg.get("source_dirs", ()),
    )


def plan(jobs, books, quota):
    # Conservative per-piece reservations: cache hits release their full limit.
    selected = []
    for job in jobs:
        try:
            limit = cost(job, books)
        except ValueError:
            continue
        if 0 < limit <= min(quota, CACHE_MAX):
            selected.append(dict(job, book_limit=limit))
            quota -= limit
    return selected


class Reader:
    """Used exclusively by the dispatcher's single book thread; memory only."""

    def __init__(self):
        self.cache = OrderedDict()
        self.cache_lock = Lock()
        self.next_get = 0
        self.hold_until = 0

    def cached_bytes(self, h, dirs):
        with self.cache_lock:
            return {
                n: size for btih, base, n, size in self.cache if btih == h and dirs.get(n) == base
            }

    def read(self, h, part, meter, allowed, remote_dir=None, filename=None):
        name = book(part)
        size = part["size"]
        fname = filename or name
        if not _safe_book_filename(fname) or Path(fname).stem.lower() != name:
            raise ValueError("unsafe book filename")
        cfg = settings()
        remote = remote_dir or remote_dir_for(h, cfg)
        if (
            not permitted(h, {}, cfg)
            or _safe_baidu_path(remote) != remote
            or (remote not in (cfg.get("source_dirs") or []) and remote != remote_dir_for(h, cfg))
        ):
            raise PermissionError("revoked book grant")
        if not allowed():
            raise PermissionError("expired book grant")
        key = (h, remote, name, size)
        with self.cache_lock:
            if key in self.cache:
                self.cache.move_to_end(key)
                return self.cache[key]
        if not meter.fits(size):
            raise ps.BudgetExceeded("cache miss requires replanning")
        if time.monotonic() < self.hold_until:
            raise RuntimeError("OpenList cooling down")
        delay = self.next_get - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        cfg = settings()
        if not approved(h, remote, cfg):
            raise PermissionError("revoked book grant")
        if not allowed():
            raise PermissionError("expired book grant")
        req = urllib.request.Request(
            DAV + quote(remote) + "/" + fname,
            headers={
                "Authorization": ps.make_auth_header(cfg["username"], cfg["password"]),
                "Accept-Encoding": "identity",
            },
            method="GET",
        )
        try:
            with meter.attempt(size), direct().open(req, timeout=90) as response:
                if (
                    response.status != 200
                    or response.headers.get("Content-Range") is not None
                    or response.headers.get("Transfer-Encoding") is not None
                    or response.headers.get("Content-Encoding", "identity") != "identity"
                    or response.headers.get("Content-Length") != str(size)
                ):
                    raise ValueError("expected exact full-book HTTP 200")
                data = b"".join(meter.chunks(response, size))
            if len(data) != size or hashlib.md5(data, usedforsecurity=False).hexdigest() != name:
                raise ValueError("book digest mismatch")
        except HTTPError as exc:
            exc.close()
            self.hold_until = time.monotonic() + (900 if exc.code in (401, 403, 429) else 60)
            raise
        except Exception:
            self.hold_until = time.monotonic() + 60
            raise
        finally:
            self.next_get = time.monotonic() + random.uniform(0.7, 2.1)
        if not approved(h, remote, settings()):
            raise PermissionError("revoked book grant")
        with self.cache_lock:
            self.cache[key] = data
            while sum(map(len, self.cache.values())) > CACHE_MAX:
                self.cache.popitem(last=False)
        if not allowed():
            raise PermissionError("expired book grant")
        return data

    def fetch(self, h, job, root, meter, allowed, remote_dir=None, book_files=None):
        path = root / (".verified-" + str(job["piece"]))
        if type(job["piece"]) is not int or job["piece"] < 0 or path.is_symlink():
            raise ValueError("bad piece path")
        if path.is_file() and path.stat().st_size == job["length"]:
            if hashlib.sha1(path.read_bytes()).hexdigest() == job["digest"]:
                return
        blocks = []
        for part in job["parts"]:
            start = part["offset"]
            end = start + part["length"]
            if not 0 <= start < end <= part["size"]:
                raise ValueError("bad span")
            stem = book(part)
            fname = (book_files or {}).get(stem)
            data = self.read(h, part, meter, allowed, remote_dir=remote_dir, filename=fname)
            blocks.append(memoryview(data)[start:end])
        piece = b"".join(blocks)
        if len(piece) != job["length"] or hashlib.sha1(piece).hexdigest() != job["digest"]:
            raise ValueError("piece digest mismatch")
        history.atomic(path, piece)
