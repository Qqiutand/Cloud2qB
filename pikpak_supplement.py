#!/usr/bin/env python3
"""WebDAV download layer and standalone (non-hot) merge/recheck CLI."""

from __future__ import annotations

import argparse
import base64
import concurrent.futures
import contextlib
import hashlib
import http.client
import http.cookiejar
import json
import os
import shutil
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

# Batch workers execute this source from stdin, even on hosts without Cloud2qB.
# They receive the DAV endpoint and staging path explicitly, never the config.
if __name__ != "supplement":
    import cloud2qb_config as config

    PIKPAK_DIR = config.STATE_DIR
    DATA_DIR = config.DATA_DIR
    DEFAULT_WEBDAV_URL = config.WEBDAV["url"]

GIB = 1024 ** 3
MIB = 1024 ** 2


class QbtClient:
    """Local qBittorrent WebUI v2 client (strictly bypasses HTTP_PROXY for localhost)."""

    def __init__(self, base_url: str, username: str, password: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.cj = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            urllib.request.HTTPCookieProcessor(self.cj),
        )
        self._login(username, password)

    def _headers(self) -> dict[str, str]:
        return {"Referer": self.base_url, "Origin": self.base_url}

    def _login(self, username: str, password: str) -> None:
        data = urllib.parse.urlencode({"username": username, "password": password}).encode("utf-8")
        req = urllib.request.Request(
            f"{self.base_url}/api/v2/auth/login",
            data=data,
            headers=self._headers(),
            method="POST",
        )
        with self.opener.open(req, timeout=10) as resp:
            body = resp.read().decode("utf-8", errors="replace").strip()
            if resp.status not in (200, 204) or body.lower().startswith("fails"):
                raise RuntimeError(f"qBittorrent login failed: HTTP {resp.status} {body!r}")

    def _get_json(self, path: str) -> object:
        req = urllib.request.Request(f"{self.base_url}{path}", headers=self._headers(), method="GET")
        with self.opener.open(req, timeout=20) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def _post_form(self, path: str, params: dict[str, str]) -> None:
        data = urllib.parse.urlencode(params).encode("utf-8")
        req = urllib.request.Request(
            f"{self.base_url}{path}",
            data=data,
            headers=self._headers(),
            method="POST",
        )
        with self.opener.open(req, timeout=20) as resp:
            resp.read()

    def get_torrent(self, torrent_hash: str) -> dict:
        items = self._get_json(f"/api/v2/torrents/info?hashes={urllib.parse.quote(torrent_hash)}")
        if not isinstance(items, list) or not items:
            raise RuntimeError(f"Torrent hash {torrent_hash} not found in local qBittorrent.")
        return items[0]

    def get_files(self, torrent_hash: str) -> list[dict]:
        items = self._get_json(f"/api/v2/torrents/files?hash={urllib.parse.quote(torrent_hash)}")
        if not isinstance(items, list):
            raise RuntimeError(f"Failed fetching file list for {torrent_hash}.")
        return items

    def stop_torrent(self, torrent_hash: str) -> None:
        try:
            self._post_form("/api/v2/torrents/stop", {"hashes": torrent_hash})
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                self._post_form("/api/v2/torrents/pause", {"hashes": torrent_hash})
            else:
                raise

    def start_torrent(self, torrent_hash: str) -> None:
        try:
            self._post_form("/api/v2/torrents/start", {"hashes": torrent_hash})
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                self._post_form("/api/v2/torrents/resume", {"hashes": torrent_hash})
            else:
                raise

    def recheck_torrent(self, torrent_hash: str) -> None:
        self._post_form("/api/v2/torrents/recheck", {"hashes": torrent_hash})


def load_qbt_client() -> QbtClient:
    creds = config.qb_credentials("local")
    return QbtClient(creds["url"], creds["username"], creds["password"])


def split_relpath(relpath: str) -> tuple[str, str]:
    clean = relpath.lstrip("/")
    if "/" in clean:
        root, inner = clean.split("/", 1)
        return root, inner
    return "", clean


def resolve_target_base(torrent: dict, files: list[dict]) -> Path:
    """Resolve active disk base directory (download_path when incomplete, else save_path)."""
    download_path = str(torrent.get("download_path") or "").strip()
    save_path = str(torrent.get("save_path") or "").strip()
    progress = float(torrent.get("progress", 0.0))

    if progress < 1.0 and download_path:
        dl_base = Path(download_path)
        if dl_base.exists():
            return dl_base
    if save_path:
        return Path(save_path)
    raise RuntimeError("Could not determine target save_path/download_path from qBittorrent.")


def find_staged_file(relpath: str, expected_size: int) -> Path | None:
    """Locate a size-verified staged file in the relay workspace (relative path or basename)."""
    candidates = [PIKPAK_DIR / relpath, PIKPAK_DIR / Path(relpath).name]
    for cand in candidates:
        try:
            st = cand.stat()
            if cand.is_file() and st.st_size == expected_size:
                return cand
        except OSError:
            continue
    return None


def export_manifests(torrent_hash: str, incomplete_files: list[dict]) -> tuple[Path, Path]:
    PIKPAK_DIR.mkdir(parents=True, exist_ok=True)
    prefix = torrent_hash[:10].lower()
    tsv_path = PIKPAK_DIR / f"{prefix}_missing_files.tsv"
    rclone_path = PIKPAK_DIR / f"{prefix}_rclone_files_from.txt"

    tsv_lines = ["index\tsize_bytes\tprogress\trelpath"]
    rclone_lines = []
    for f in incomplete_files:
        relpath = str(f["name"])
        _, inner = split_relpath(relpath)
        tsv_lines.append(f"{f['index']}\t{f['size']}\t{f['progress']:.6f}\t{relpath}")
        rclone_lines.append(inner)

    tsv_path.write_text("\n".join(tsv_lines) + "\n", encoding="utf-8")
    rclone_path.write_text("\n".join(rclone_lines) + "\n", encoding="utf-8")
    return tsv_path, rclone_path


def cmd_status(client: QbtClient, torrent_hash: str) -> int:
    torrent = client.get_torrent(torrent_hash)
    files = client.get_files(torrent_hash)

    complete = [f for f in files if float(f.get("progress", 0.0)) >= 1.0]
    incomplete = [f for f in files if float(f.get("progress", 0.0)) < 1.0]
    zero_files = [f for f in incomplete if float(f.get("progress", 0.0)) == 0.0]
    partial_files = [f for f in incomplete if 0.0 < float(f.get("progress", 0.0)) < 1.0]

    total_bytes = sum(int(f["size"]) for f in files)
    complete_bytes = sum(int(f["size"]) for f in complete)
    incomplete_full_bytes = sum(int(f["size"]) for f in incomplete)
    root_folder, _ = split_relpath(files[0]["name"]) if files else ("", "")
    target_base = resolve_target_base(torrent, files)

    tsv_path, rclone_path = export_manifests(torrent_hash, incomplete)

    staged_matches = 0
    staged_bytes = 0
    for f in incomplete:
        if find_staged_file(f["name"], int(f["size"])) is not None:
            staged_matches += 1
            staged_bytes += int(f["size"])

    print(f"Torrent Name    : {torrent['name']}")
    print(f"Hash            : {torrent_hash}")
    print(f"Root Folder     : {root_folder}")
    print(f"State / Progress: {torrent['state']} / {float(torrent['progress']) * 100:.2f}%")
    print(f"Active Target   : {target_base / root_folder if root_folder else target_base}")
    print(f"Total Files     : {len(files)} ({total_bytes / GIB:.3f} GiB)")
    print(f"Complete (100%) : {len(complete)} files ({complete_bytes / GIB:.3f} GiB) — skipped")
    print(
        f"Incomplete (<1) : {len(incomplete)} files "
        f"({len(zero_files)} zero + {len(partial_files)} partial, {incomplete_full_bytes / GIB:.3f} GiB to supplement)"
    )
    print(f"Staged in pikpak: {staged_matches}/{len(incomplete)} size-verified ({staged_bytes / GIB:.3f} GiB)")
    print(f"Manifest (TSV)  : {tsv_path}")
    print(f"Manifest (rclone): {rclone_path}")
    return 0


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_CDN_LOCK = threading.Lock()
_CDN_CACHE: dict[str, tuple[str, float]] = {}
_CDN_FLIGHT: dict[str, threading.Lock] = {}
_CDN_FILE_SEMS: dict[str, threading.Semaphore] = {}
_CDN_FILE_LIMIT = 4
_CDN_TTL = 480.0
_DAV_302_SEM = threading.Semaphore(2)
_DAV_PACE_LOCK = threading.Lock()
_DAV_NEXT_TS = 0.0
_TLS_POOL = threading.local()
_NO_REDIRECT_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirectHandler())


def invalidate_cdn_url(dav_url: str) -> None:
    with _CDN_LOCK:
        _CDN_CACHE.pop(dav_url, None)


def resolve_cdn_url(dav_url: str, auth: str, timeout: float = 20.0) -> str | None:
    global _DAV_NEXT_TS
    now = time.monotonic()
    with _CDN_LOCK:
        hit = _CDN_CACHE.get(dav_url)
        if hit and hit[1] > now:
            return hit[0]
        flight = _CDN_FLIGHT.setdefault(dav_url, threading.Lock())
    with flight:
        now = time.monotonic()
        with _CDN_LOCK:
            hit = _CDN_CACHE.get(dav_url)
            if hit and hit[1] > now:
                return hit[0]
        with _DAV_302_SEM:
            with _DAV_PACE_LOCK:
                wait_s = max(0.0, _DAV_NEXT_TS - time.monotonic())
                _DAV_NEXT_TS = max(time.monotonic(), _DAV_NEXT_TS) + 0.18
            if wait_s > 0:
                time.sleep(wait_s)
            req = urllib.request.Request(
                dav_url,
                headers={"Authorization": auth, "Range": "bytes=0-0", "Accept-Encoding": "identity"},
                method="GET",
            )
            location = None
            try:
                with _NO_REDIRECT_OPENER.open(req, timeout=timeout) as resp:
                    resp.close()
                    return None
            except urllib.error.HTTPError as exc:
                try:
                    if exc.code in (301, 302, 303, 307, 308):
                        location = (exc.headers or {}).get("Location")
                    else:
                        if exc.code == 429:
                            ra = (exc.headers or {}).get("Retry-After", "")
                            pause = min(float(ra), 30.0) if ra.isdigit() else 5.0
                            with _DAV_PACE_LOCK:
                                _DAV_NEXT_TS = max(_DAV_NEXT_TS, time.monotonic() + pause)
                        raise
                finally:
                    exc.close()
        if not location:
            return None
        target = urllib.parse.urlsplit(location)
        if target.scheme != "https" or not target.hostname or target.username is not None:
            raise ValueError("unsafe CDN redirect")
        with _CDN_LOCK:
            if len(_CDN_CACHE) >= 4096:
                cutoff = time.monotonic()
                stale = [k for k, (_, exp) in _CDN_CACHE.items() if exp <= cutoff]
                for k in stale or list(_CDN_CACHE)[:1024]:
                    _CDN_CACHE.pop(k, None)
            _CDN_CACHE[dav_url] = (location, time.monotonic() + _CDN_TTL)
        return location


@contextlib.contextmanager
def open_cdn_keepalive(stats: "PullStats", cdn_url: str, headers: dict[str, str], timeout: float):
    parsed = urllib.parse.urlsplit(cdn_url)
    host = parsed.hostname or ""
    port = parsed.port or 443
    path_q = (parsed.path or "/") + (f"?{parsed.query}" if parsed.query else "")
    conns: dict[tuple[str, int], http.client.HTTPSConnection] = getattr(_TLS_POOL, "conns", None)
    if conns is None:
        conns = {}
        _TLS_POOL.conns = conns
    key = (host, port)
    start = time.monotonic()
    with stats.lock:
        stats.active += 1
        stats.peak = max(stats.active, stats.peak)
    header_time = None
    status = None
    error = None
    retry_after = None
    conn = conns.get(key)
    resp = None
    reused = conn is not None
    try:
        for try_idx in range(2):
            if conn is None:
                conn = http.client.HTTPSConnection(host, port, timeout=timeout)
                conns[key] = conn
            else:
                conn.timeout = timeout
            try:
                req_hdrs = {**headers, "Connection": "keep-alive"}
                conn.request("GET", path_q, headers=req_hdrs)
                resp = conn.getresponse()
                break
            except (OSError, http.client.HTTPException):
                with contextlib.suppress(Exception):
                    conn.close()
                conns.pop(key, None)
                conn = None
                if not reused or try_idx == 1:
                    raise
                reused = False
        header_time = time.monotonic()
        status = resp.status
        retry_after = resp.getheader("Retry-After")
        if status >= 400:
            with contextlib.suppress(Exception):
                resp.read()
            if resp.will_close:
                with contextlib.suppress(Exception):
                    conn.close()
                conns.pop(key, None)
            raise urllib.error.HTTPError(cdn_url, status, resp.reason, resp.headers, None)
        clean_finish = False
        try:
            yield resp
            if not resp.will_close and (resp.length is None or resp.length == 0):
                clean_finish = True
        finally:
            if not clean_finish:
                with contextlib.suppress(Exception):
                    conn.close()
                conns.pop(key, None)
    except Exception as exc:
        error = type(getattr(exc, "reason", exc)).__name__
        raise
    finally:
        end = time.monotonic()
        with stats.lock:
            stats.active -= 1
            stats.last_finishes[threading.get_ident()] = end
            if header_time:
                stats.bodies.append((header_time, end))
            stats.attempts.append(
                (status, (header_time or end) - start, end - (header_time or end), error, bool(retry_after))
            )


class CrossHostSafeRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Strip Authorization header when a 302 redirect crosses to a different host (e.g. dav -> dl-* CDN)."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        target = urllib.parse.urlsplit(newurl)
        if target.scheme != "https" or not target.hostname or target.username is not None:
            raise urllib.error.HTTPError(req.full_url, code, "unsafe redirect", headers, fp)
        new_req = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new_req is not None:
            if urllib.parse.urlsplit(req.full_url).netloc.lower() != target.netloc.lower():
                new_req.remove_header("Authorization")
            # urllib otherwise drains the entire 3xx body outside our byte budget.
            if fp is not None:
                fp.close()
        return new_req


def build_webdav_opener(proxy: str | None) -> urllib.request.OpenerDirector:
    proxies = {"http": proxy, "https": proxy} if proxy else {}
    return urllib.request.build_opener(urllib.request.ProxyHandler(proxies), CrossHostSafeRedirectHandler())


def make_auth_header(user: str, password: str) -> str:
    token = base64.b64encode(f"{user}:{password}".encode("utf-8")).decode("ascii")
    return f"Basic {token}"


def encode_dav_path(path: str) -> str:
    parts = [urllib.parse.quote(seg, safe="") for seg in path.split("/") if seg]
    return "/" + "/".join(parts)


def webdav_propfind_children(
    opener: urllib.request.OpenerDirector,
    base_url: str,
    auth_header: str,
    remote_path: str,
) -> list[str]:
    url = base_url.rstrip("/") + encode_dav_path(remote_path)
    if not url.endswith("/"):
        url += "/"
    req = urllib.request.Request(
        url,
        data=b'<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:"><D:prop><D:resourcetype/></D:prop></D:propfind>',
        headers={
            "Authorization": auth_header,
            "Depth": "1",
            "Content-Type": "application/xml; charset=utf-8",
        },
        method="PROPFIND",
    )
    with opener.open(req, timeout=20) as resp:
        raw = resp.read()
    root = ET.fromstring(raw)
    results: list[str] = []
    for elem in root.iter():
        if elem.tag.endswith("}href") or elem.tag == "href":
            href = (elem.text or "").strip()
            if not href:
                continue
            parsed_path = urllib.parse.unquote(urllib.parse.urlparse(href).path).rstrip("/")
            if parsed_path and parsed_path != remote_path.rstrip("/"):
                results.append(parsed_path)
    return results


def propfind_sizes(opener, base_url: str, auth: str, remote_dir: str) -> dict[str, tuple[str, int]]:
    """Return {basename: (remote_full_path, exact_byte_size)} for remote_dir via PROPFIND Depth: 1."""
    norm_dir = "/" + remote_dir.strip("/")
    url = base_url + encode_dav_path(norm_dir) + "/"
    body = (
        b'<?xml version="1.0" encoding="utf-8"?>'
        b'<D:propfind xmlns:D="DAV:"><D:prop><D:resourcetype/><D:getcontentlength/></D:prop></D:propfind>'
    )
    last_err: Exception | None = None
    for attempt in range(4):
        try:
            req = urllib.request.Request(
                url,
                data=body,
                headers={
                    "Authorization": auth,
                    "Depth": "1",
                    "Content-Type": "application/xml; charset=utf-8",
                },
                method="PROPFIND",
            )
            with opener.open(req, timeout=30) as resp:
                raw = resp.read()
            root = ET.fromstring(raw)
            out: dict[str, tuple[str, int]] = {}
            for elem in root.iter():
                if elem.tag.endswith("}response") or elem.tag == "response":
                    href = ""
                    sz_val: int | None = None
                    for sub in elem.iter():
                        if (sub.tag.endswith("}href") or sub.tag == "href") and sub.text:
                            href = urllib.parse.unquote(urllib.parse.urlparse(sub.text.strip()).path).rstrip("/")
                        elif (sub.tag.endswith("}getcontentlength") or sub.tag == "getcontentlength") and sub.text:
                            try:
                                sz_val = int(sub.text.strip())
                            except ValueError:
                                sz_val = None
                    if href and href != norm_dir and sz_val is not None:
                        bname = href.rsplit("/", 1)[-1]
                        out[bname] = (href, sz_val)
            return out
        except Exception as exc:
            last_err = exc
            time.sleep(0.8 * (attempt + 1))
    raise RuntimeError(f"PROPFIND failed on {remote_dir}: {last_err}")


def discover_remote_dir(
    opener: urllib.request.OpenerDirector,
    base_url: str,
    auth_header: str,
    root_folder: str,
) -> str:
    probe_roots = ["/", "/My Pack", "/云下载"]
    seen_top: list[str] = []
    for probe in probe_roots:
        try:
            children = webdav_propfind_children(opener, base_url, auth_header, probe)
        except Exception:
            continue
        if probe == "/":
            seen_top = children
        for child in children:
            name = child.rstrip("/").rsplit("/", 1)[-1]
            if name == root_folder or (root_folder and root_folder in name):
                return child
    hint = ", ".join(seen_top[:10]) if seen_top else "(none discovered)"
    raise RuntimeError(
        f"Could not auto-locate '{root_folder}' under {probe_roots}. "
        f"Top-level folders seen: {hint}. Pass --remote-dir explicitly."
    )


class PullStats:
    """One per B batch. No credentials, signed URLs or request bodies in diagnostics."""

    def __init__(self):
        self.start = time.monotonic()
        self.lock = threading.Lock()
        self.attempts = []
        self.retry_seconds = 0.0
        self.active = self.peak = 0
        self.bodies = []
        self.last_finishes = {}

    def open(self, opener, req, timeout):
        import contextlib

        @contextlib.contextmanager
        def timed():
            start = time.monotonic()
            with self.lock:
                self.active += 1
                self.peak = max(self.active,self.peak)
            header_time = None
            status = None
            error = None
            retry_after = None
            try:
                with opener.open(req, timeout=timeout) as resp:
                    header_time = time.monotonic()
                    status = resp.status
                    yield resp
            except Exception as exc:
                error = type(getattr(exc, 'reason', exc)).__name__
                if isinstance(exc, urllib.error.HTTPError):
                    status = exc.code
                    retry_after = (exc.headers or {}).get('Retry-After')
                raise
            finally:
                end = time.monotonic()
                with self.lock:
                    self.active -= 1
                    self.last_finishes[threading.get_ident()] = end
                    if header_time:
                        self.bodies.append((header_time, end))
                    self.attempts.append((status, (header_time or end)-start,
                                          end-(header_time or end), error, bool(retry_after)))
        return timed()

    def backoff(self, seconds):
        with self.lock:
            self.retry_seconds += seconds
        time.sleep(seconds)

    def summary(self, fresh_bytes):
        from collections import Counter
        elapsed = max(.001, time.monotonic()-self.start)
        events=sorted((t,change) for lo,hi in self.bodies for t,change in ((lo,1),(hi,-1)))
        live = peak_body = 0
        for _,change in events:
            live+=change
            peak_body=max(live,peak_body)
        ends=sorted(self.last_finishes.values())
        return dict(wall_s=round(elapsed,2), fresh_bytes=fresh_bytes,
                    peak_requests=self.peak, peak_bodies=peak_body,
                    avg_inflight=round(sum(r[1]+r[2] for r in self.attempts)/elapsed,2),
                    avg_bodies=round(sum(r[2] for r in self.attempts)/elapsed,2),
                    final_worker_tail_s=round(ends[-1]-ends[-2],2) if len(ends)>1 else None,
                    effective_kib_s=round(fresh_bytes/1024/elapsed,1),
                    attempts=len(self.attempts),
                    http=dict(Counter(str(row[0]) for row in self.attempts if row[0])),
                    errors=dict(Counter(row[3] for row in self.attempts if row[3])),
                    retry_after_count=sum(row[4] for row in self.attempts),
                    worker_header_s=round(sum(row[1] for row in self.attempts),2),
                    worker_body_s=round(sum(row[2] for row in self.attempts),2),
                    worker_backoff_s=round(self.retry_seconds,2))


class BudgetExceeded(Exception):
    pass


class BatchMeter:
    """The worker holds the staging flock for our lifetime. Threads reserve an
    attempt in memory, but only the next read window is at risk on process death.
    Persist that window *before* reading. Never re-spend an interrupted window or
    report it as confirmed traffic; expose the uncertainty in diagnostics.
    """

    def __init__(self, path=None, limit=None):
        self.path, self.limit = path, limit
        self.lock = threading.Lock()
        self.pulled = self.pending = 0
        self.remaining = {}  # unread portion of each active attempt, keyed by thread
        if path is not None and path.exists():
            record = json.loads(path.read_text())
            self.pulled, self.pending = record["pulled"], record["pending"]
            if any(type(n) is not int or n < 0 for n in (self.pulled, self.pending)):
                raise ValueError("bad byte meter")
        self.initial = self.pulled
        self.uncertain = self.pending
        self.broken = False

    def save(self):
        if self.path is None:
            return
        # Fail closed on any storage error, including an interrupted rename.
        if self.broken:
            raise BudgetExceeded
        self.broken = True
        with tempfile.NamedTemporaryFile(dir=self.path.parent, mode="w", delete=False) as tmp:
            json.dump({"pulled": self.pulled, "pending": self.pending}, tmp)
            tmp.flush()
            os.fsync(tmp.fileno())
        os.replace(tmp.name, self.path)
        fd = os.open(self.path.parent, os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        self.broken = False

    def fits(self, n):
        spent = self.pulled + self.uncertain + sum(self.remaining.values())
        return not self.broken and (self.limit is None or spent + n <= self.limit)

    @contextlib.contextmanager
    def attempt(self, size):
        key = threading.get_ident()
        with self.lock:
            if not self.fits(size):
                raise BudgetExceeded
            self.remaining[key] = size
        try:
            yield
        finally:
            with self.lock:
                del self.remaining[key]

    def chunks(self, resp, size):
        # read1 exposes partial progress even if the next socket read times out.
        read = resp.read1 if isinstance(resp, http.client.HTTPResponse) else resp.read
        key = threading.get_ident()
        while size:
            window = min(size, MIB)
            with self.lock:
                if self.broken or window > self.remaining[key]:
                    raise BudgetExceeded
                self.pending += window
                self.save()
            chunk = bytearray()
            try:
                while len(chunk) < window:
                    try:
                        data = read(window - len(chunk))
                    except http.client.IncompleteRead as exc:
                        chunk.extend(exc.partial)
                        raise
                    if not data:
                        raise OSError("short DAV response")
                    chunk.extend(data)
                    if len(chunk) > window:
                        raise OSError("oversized DAV read")
            finally:
                with self.lock:
                    self.remaining[key] -= len(chunk)
                    self.pulled += len(chunk)
                    self.pending -= window
                    self.save()
            size -= len(chunk)
            yield chunk


def download_dav(opener, base_url, auth, folder, parts, dest, stats, meter,
                 max_retries=5, digest=None, space=None):
    """Stage one whole file or one ordered, SHA-1 authenticated v1 piece."""
    length = sum(p["length"] for p in parts)
    use_cdn_pool = isinstance(opener, urllib.request.OpenerDirector)
    last_err = "unknown"
    for attempt in range(max_retries):
        tmp = None
        delay = min(1.5 ** attempt, 12.0)
        last_dav_url = None
        try:
            with meter.lock:
                if not meter.fits(length):
                    raise BudgetExceeded
            sha = hashlib.sha1() if digest else None
            with tempfile.NamedTemporaryFile(dir=dest.parent, delete=False, buffering=0) as out:
                tmp = Path(out.name)
                for p in parts:
                    start, n = p["offset"], p["length"]
                    end = start + n - 1
                    remote = folder.rstrip("/") + "/" + split_relpath(p["name"])[1]
                    url = base_url.rstrip("/") + encode_dav_path(remote)
                    last_dav_url = url
                    got = 0
                    resumes = 0
                    while got < n:
                        cur_start = start + got
                        rem = n - got
                        range_hdrs = {"Accept-Encoding": "identity"}
                        if digest:
                            range_hdrs["Range"] = f"bytes={cur_start}-{end}"
                        cdn_url = (
                            resolve_cdn_url(url, auth, timeout=20.0)
                            if use_cdn_pool and auth
                            else None
                        )
                        if cdn_url:
                            with _CDN_LOCK:
                                file_sem = _CDN_FILE_SEMS.setdefault(url, threading.Semaphore(_CDN_FILE_LIMIT))
                            @contextlib.contextmanager
                            def _guarded_cdn(file_sem=file_sem, cdn_url=cdn_url, range_hdrs=range_hdrs):
                                with file_sem:
                                    with open_cdn_keepalive(
                                        stats, cdn_url, range_hdrs, timeout=25 if digest else 60
                                    ) as r:
                                        yield r
                            ctx = _guarded_cdn()
                        else:
                            headers = {"Authorization": auth, **range_hdrs}
                            req = urllib.request.Request(url, headers=headers)
                            ctx = stats.open(opener, req, timeout=25 if digest else 60)
                        prev_got = got
                        try:
                            with meter.attempt(rem):
                                with ctx as resp:
                                    if (resp.status != (206 if digest else 200)
                                            or resp.headers.get("Content-Encoding", "identity").lower() != "identity"
                                            or resp.headers.get("Content-Length", str(rem)) != str(rem)
                                            or resp.headers.get("Content-Range") != (
                                                f"bytes {cur_start}-{end}/{p['size']}" if digest else None)):
                                        raise ValueError("invalid DAV response")
                                    part_deadline = (
                                        time.monotonic() + max(35.0, rem / (128 * 1024))
                                        if digest
                                        else None
                                    )
                                    for chunk in meter.chunks(resp, rem):
                                        if part_deadline is not None and time.monotonic() > part_deadline:
                                            raise TimeoutError("slow CDN connection")
                                        with space(len(chunk)) if space else contextlib.nullcontext():
                                            if out.write(chunk) != len(chunk):
                                                raise OSError("short staging write")
                                        if sha:
                                            sha.update(chunk)
                                        got += len(chunk)
                        except (OSError, http.client.HTTPException) as exc:
                            # Resume mid-stream Range drops without discarding already-written MiBs
                            if (
                                digest
                                and got > prev_got
                                and got < n
                                and resumes < 4
                                and not isinstance(exc, BudgetExceeded)
                                and meter.fits(n - got)
                            ):
                                resumes += 1
                                last_err = f"{type(exc).__name__}({str(exc)[:40]})"
                                continue
                            raise
                if sha and sha.hexdigest() != digest.lower():
                    raise ValueError("piece verification failed")
                os.fsync(out.fileno())
            os.replace(tmp, dest)
            return "downloaded", length
        except urllib.error.HTTPError as exc:
            last_err = f"HTTP {exc.code}"
            with contextlib.suppress(Exception):
                exc.close()
            if last_dav_url and exc.code in (401, 403, 404, 410):
                invalidate_cdn_url(last_dav_url)
            if exc.code not in (401, 403, 404, 410, 429, 500, 502, 503, 504):
                raise
            retry_after = (exc.headers or {}).get("Retry-After", "")
            if retry_after.isdigit():
                delay = min(float(retry_after), 20.0)
        except TimeoutError as exc:
            last_err = f"TimeoutError({exc})"
            pass  # drop slow TCP socket via keepalive cleanup; keep 302 URL cached for fast retry
        except (OSError, http.client.HTTPException, ValueError) as exc:
            last_err = f"{type(exc).__name__}({str(exc)[:40]})"
            if last_dav_url:
                invalidate_cdn_url(last_dav_url)
        finally:
            if tmp is not None:
                tmp.unlink(missing_ok=True)
        with meter.lock:
            if attempt + 1 == max_retries or not meter.fits(length):
                break
        stats.backoff(delay)
    raise RuntimeError(f"DAV download failed: {last_err}")


def download_one_webdav(
    opener: urllib.request.OpenerDirector,
    base_url: str,
    auth_header: str,
    remote_dir: str,
    relpath: str,
    expected_size: int,
    max_retries: int = 5,
    stats: PullStats | None = None,
    meter: BatchMeter | None = None,
    space=None,
    staging=None,
) -> tuple[str, int]:
    stats = stats or PullStats()
    dest = (staging or PIKPAK_DIR) / relpath
    try:
        if dest.is_file() and dest.stat().st_size == expected_size:
            return "skipped", 0
    except OSError:
        pass

    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dict(name=relpath, offset=0, length=expected_size, size=expected_size)
    return download_dav(opener, base_url, auth_header, remote_dir, [part], dest, stats,
                        meter or BatchMeter(), max_retries, space=space)


def cmd_pull_webdav(
    client: QbtClient,
    torrent_hash: str,
    webdav_url: str,
    user: str,
    password: str,
    remote_dir: str | None,
    workers: int,
    proxy: str | None,
) -> int:
    if not user or not password:
        raise RuntimeError(
            "Missing WebDAV credentials. Pass --webdav-user / --webdav-pass "
            "or set CLOUD2QB_WEBDAV_USER / CLOUD2QB_WEBDAV_PASSWORD."
        )
    files = client.get_files(torrent_hash)
    incomplete = [f for f in files if float(f.get("progress", 0.0)) < 1.0]
    if not incomplete:
        print("Torrent is already 100% complete in qBittorrent; nothing to pull.")
        return 0

    export_manifests(torrent_hash, incomplete)
    root_folder, _ = split_relpath(incomplete[0]["name"])
    opener = build_webdav_opener(proxy)
    auth_header = make_auth_header(user, password)

    resolved_remote = remote_dir
    if not resolved_remote:
        print(f"Auto-discovering '{root_folder}' on {webdav_url} ...")
        resolved_remote = discover_remote_dir(opener, webdav_url, auth_header, root_folder)
    print(f"Remote WebDAV folder: {resolved_remote}")
    total_missing_bytes = sum(int(f["size"]) for f in incomplete)
    print(
        f"Pulling ONLY {len(incomplete)} incomplete files ({total_missing_bytes / GIB:.3f} GiB) "
        f"with workers={workers} into {PIKPAK_DIR / root_folder} ..."
    )

    lock = threading.Lock()
    stats = {"downloaded": 0, "skipped": 0, "failed": 0, "bytes": 0, "last_report_bytes": 0}
    failed_items: list[tuple[str, str]] = []
    start_ts = time.monotonic()

    def worker_fn(item: dict) -> None:
        relpath = str(item["name"])
        expected_size = int(item["size"])
        try:
            status, nbytes = download_one_webdav(
                opener, webdav_url, auth_header, resolved_remote, relpath, expected_size
            )
            with lock:
                stats[status] += 1
                stats["bytes"] += nbytes
                done_cnt = stats["downloaded"] + stats["skipped"] + stats["failed"]
                if (
                    done_cnt % 50 == 0
                    or (stats["bytes"] - stats["last_report_bytes"]) >= 100 * MIB
                    or done_cnt == len(incomplete)
                ):
                    stats["last_report_bytes"] = stats["bytes"]
                    elapsed = max(time.monotonic() - start_ts, 0.001)
                    speed_mib = (stats["bytes"] / MIB) / elapsed
                    print(
                        f"[{done_cnt}/{len(incomplete)}] downloaded={stats['downloaded']} "
                        f"skipped={stats['skipped']} failed={stats['failed']} "
                        f"fetched={stats['bytes'] / GIB:.3f} GiB ({speed_mib:.2f} MiB/s)",
                        flush=True,
                    )
        except Exception as exc:
            with lock:
                stats["failed"] += 1
                failed_items.append((relpath, str(exc)))

    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        list(pool.map(worker_fn, incomplete))

    print(
        f"WebDAV pull finished: downloaded={stats['downloaded']}, skipped={stats['skipped']}, "
        f"failed={stats['failed']}, total_fetched={stats['bytes'] / GIB:.3f} GiB"
    )
    if failed_items:
        print("First 10 failures:")
        for rel, err in failed_items[:10]:
            print(f"  - {rel}: {err}")
        return 1
    return 0


def hardlink_or_copy(src: Path, dst: Path) -> str:
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.exists() or dst.is_symlink():
        dst.unlink()
    try:
        os.link(src, dst)
        return "hardlink"
    except OSError:
        tmp = dst.with_name(dst.name + ".merge.tmp")
        try:
            shutil.copyfile(src, tmp)
            os.replace(tmp, dst)
        finally:
            if tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass
        return "copy"


def cmd_merge_and_recheck(client: QbtClient, torrent_hash: str, cleanup_after: bool) -> int:
    torrent = client.get_torrent(torrent_hash)
    files = client.get_files(torrent_hash)
    incomplete = [f for f in files if float(f.get("progress", 0.0)) < 1.0]
    if not incomplete:
        print("Torrent is already 100% complete in qBittorrent; nothing to merge.")
        return 0

    root_folder, _ = split_relpath(incomplete[0]["name"])
    target_base = resolve_target_base(torrent, files)

    matches: list[tuple[dict, Path]] = []
    for f in incomplete:
        staged = find_staged_file(f["name"], int(f["size"]))
        if staged is not None:
            matches.append((f, staged))

    if not matches:
        print(
            f"No size-verified missing files found under {PIKPAK_DIR} for hash {torrent_hash}. "
            f"Run --pull-webdav or place downloaded files into {PIKPAK_DIR / root_folder} first.",
            file=sys.stderr,
        )
        return 1

    match_bytes = sum(int(f["size"]) for f, _ in matches)
    print(
        f"Found {len(matches)}/{len(incomplete)} size-verified staged files ({match_bytes / GIB:.3f} GiB). "
        f"Target dir: {target_base / root_folder if root_folder else target_base}"
    )

    print("Stopping torrent in qBittorrent ...")
    client.stop_torrent(torrent_hash)
    time.sleep(2.0)

    linked = 0
    copied = 0
    staged_paths: list[Path] = []
    for f, src in matches:
        dst = target_base / str(f["name"])
        mode = hardlink_or_copy(src, dst)
        if mode == "hardlink":
            linked += 1
        else:
            copied += 1
        staged_paths.append(src)

    print(f"Merged {len(matches)} files (hardlinked={linked}, copied={copied}). Triggering Force Recheck ...")
    client.recheck_torrent(torrent_hash)

    time.sleep(2.0)
    deadline = time.monotonic() + 300.0
    final_torrent = client.get_torrent(torrent_hash)
    while time.monotonic() < deadline:
        state = str(final_torrent.get("state", ""))
        prog = float(final_torrent.get("progress", 0.0))
        if not state.startswith("checking"):
            break
        print(f"  checking... state={state}, progress={prog * 100:.2f}%", flush=True)
        time.sleep(2.0)
        final_torrent = client.get_torrent(torrent_hash)

    final_prog = float(final_torrent.get("progress", 0.0))
    print(f"Recheck finished: state={final_torrent.get('state')}, progress={final_prog * 100:.2f}%")
    print("Starting torrent in qBittorrent ...")
    client.start_torrent(torrent_hash)

    if cleanup_after:
        if final_prog >= 0.9999:
            removed = 0
            for sp in staged_paths:
                try:
                    if sp.exists():
                        sp.unlink()
                        removed += 1
                except OSError:
                    pass
            staged_root = PIKPAK_DIR / root_folder if root_folder else None
            if staged_root and staged_root.is_dir():
                try:
                    staged_root.rmdir()
                except OSError:
                    pass
            print(f"Cleanup complete: removed {removed} staged hardlink references from {PIKPAK_DIR}.")
        else:
            print(
                f"Skipping --cleanup-after because verified progress is {final_prog * 100:.2f}% (< 100%).",
                file=sys.stderr,
            )
    return 0


def load_webdav_defaults() -> tuple[str, str, str]:
    dav = config.WEBDAV
    return DEFAULT_WEBDAV_URL, dav["username"], dav["password"]


def parse_args() -> argparse.Namespace:
    default_url, default_user, default_pass = load_webdav_defaults()
    ap = argparse.ArgumentParser(
        description="Incremental PikPak supplement downloader + zero-copy hardlink merger for qBittorrent."
    )
    ap.add_argument("--hash", required=True, help="Target torrent infohash.")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--status", action="store_true", help="Inspect missing files and export manifests (default).")
    mode.add_argument("--pull-webdav", action="store_true", help="Download ONLY missing/partial files from PikPak WebDAV.")
    mode.add_argument(
        "--merge-and-recheck",
        action="store_true",
        help="Stop torrent, hardlink-merge verified staged files, Force Recheck, and start seeding.",
    )
    ap.add_argument("--webdav-url", default=default_url, help=f"PikPak WebDAV URL (default: {default_url}).")
    ap.add_argument("--webdav-user", default=default_user, help="PikPak WebDAV username.")
    ap.add_argument("--webdav-pass", default=default_pass, help="PikPak WebDAV password.")
    ap.add_argument("--remote-dir", default=None, help="Explicit remote WebDAV folder path (auto-discovered if omitted).")
    ap.add_argument("--workers", type=int, default=4, help="Concurrent WebDAV download workers (default: 4).")
    ap.add_argument("--proxy", default=None, help="Optional HTTP/HTTPS proxy URL for WebDAV (e.g. http://127.0.0.1:7897).")
    ap.add_argument(
        "--cleanup-after",
        action="store_true",
        help="With --merge-and-recheck: remove staged files in the relay workspace once Force Recheck hits 100%%.",
    )
    return ap.parse_args()


def main() -> int:
    args = parse_args()
    torrent_hash = args.hash.strip().lower()
    if len(torrent_hash) != 40 or any(c not in "0123456789abcdef" for c in torrent_hash):
        raise SystemExit("Expected a 40-character v1 infohash")
    client = load_qbt_client()

    if args.pull_webdav:
        return cmd_pull_webdav(
            client,
            torrent_hash=torrent_hash,
            webdav_url=args.webdav_url,
            user=args.webdav_user,
            password=args.webdav_pass,
            remote_dir=args.remote_dir,
            workers=args.workers,
            proxy=args.proxy,
        )
    if args.merge_and_recheck:
        return cmd_merge_and_recheck(client, torrent_hash=torrent_hash, cleanup_after=args.cleanup_after)
    return cmd_status(client, torrent_hash=torrent_hash)


if __name__ == "__main__":
    raise SystemExit(main())
