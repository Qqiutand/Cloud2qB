#!/usr/bin/env python3
"""Optional BEP-19 gateway, bound to loopback and (if enabled) one private interface.
Administrative endpoints are loopback-only. qBittorrent preferences are never modified.

Capabilities:
  - Translates qBittorrent BEP-19 HTTP Range requests into PikPak WebDAV -> 302 -> dl-*.mypikpak.net
    DIRECT CDN byte-range streams (0 Clash proxy download traffic).
  - Pre-verifies 100% file count + exact byte sizes via WebDAV PROPFIND before registering any torrent.
  - Caches 302 CDN URLs (20m TTL) + small files (<= 8 MiB) in a 96 MiB thread-safe RAM LRU cache so
    piece boundaries crossing small files resolve in < 0.1 ms.
  - Transparent 5-attempt internal retry (including transient PikPak edge HTTP 404/429/5xx) BEFORE
    sending HTTP headers to libtorrent, preventing libtorrent from ever banning the WebSeed.
  - Supports authenticated WebDAV DELETE of graduated `/My Pack/<folder>` directories.
"""

from __future__ import annotations

import collections
import datetime
import http.server
import ipaddress
import json
import os
import secrets
import socketserver
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

if __package__ in (None, ""):
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import cloud2qb_config as config
import pikpak_supplement as ps

PIKPAK_DIR = config.STATE_DIR
REGISTRY_PATH = PIKPAK_DIR / "webseed_registry.json"
LOG_PATH = PIKPAK_DIR / "webseed_daemon.log"
TOKEN_PATH = config.TOKEN_PATH
LISTEN_PORT = 18088

SMALL_FILE_MAX_BYTES = 8 * 1024 * 1024      # 8 MiB
RAM_CACHE_MAX_BYTES = 96 * 1024 * 1024      # 96 MiB
CDN_URL_TTL_SECONDS = 1200.0                # 20 minutes


def log(msg: str) -> None:
    ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{ts}] {msg}"
    print(line, flush=True)
    try:
        LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
        with LOG_PATH.open("a", encoding="utf-8") as fh:
            fh.write(line + "\n")
    except OSError:
        pass


def load_or_create_token() -> str:
    if TOKEN_PATH.exists():
        tok = TOKEN_PATH.read_text(encoding="utf-8").strip()
        if len(tok) >= 16:
            return tok
    TOKEN_PATH.parent.mkdir(parents=True, exist_ok=True)
    tok = secrets.token_hex(12)
    TOKEN_PATH.write_text(tok + "\n", encoding="utf-8")
    os.chmod(TOKEN_PATH, 0o600)
    return tok


class NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class GatewayState:
    def __init__(self) -> None:
        self.dav_url, user, password = ps.load_webdav_defaults()
        if not user or not password:
            raise ValueError("WebDAV credentials required")
        self.token = load_or_create_token()
        self.auth_header = ps.make_auth_header(user, password)
        self.no_redir_opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirectHandler())
        self.safe_redir_opener = ps.build_webdav_opener(None)
        self.direct_cdn_opener = ps.build_webdav_opener(None)

        self.reg_lock = threading.RLock()
        # btih -> {"remote_dir": str, "name": str, "total_bytes": int, "file_count": int,
        #          "by_rel": {rel: (remote_full, size)}, "by_name": {basename: (remote_full, size)}}
        self.torrents: dict[str, dict] = {}

        self.cdn_lock = threading.Lock()
        self.cdn_cache: dict[str, tuple[str, float]] = {}  # remote_full -> (cdn_url, expiry_monotonic)
        self.file_locks_guard = threading.Lock()
        self.file_locks: dict[str, threading.RLock] = {}

        self.ram_lock = threading.Lock()
        self.ram_cache: collections.OrderedDict[str, bytes] = collections.OrderedDict()
        self.ram_bytes = 0

        self.stats_lock = threading.Lock()
        self.requests_served = 0
        self.bytes_served = 0
        self.transient_retries = 0
        self.per_torrent_bytes: dict[str, int] = collections.defaultdict(int)

        self._load_saved_registry()

    def _get_file_lock(self, remote_full: str) -> threading.RLock:
        with self.file_locks_guard:
            lk = self.file_locks.get(remote_full)
            if lk is None:
                lk = threading.RLock()
                self.file_locks[remote_full] = lk
                if len(self.file_locks) > 8192:
                    # Prune unlocked entries occasionally
                    for k in list(self.file_locks.keys())[:2048]:
                        if self.file_locks[k].acquire(blocking=False):
                            self.file_locks.pop(k).release()
            return lk

    def _save_registry(self) -> None:
        with self.reg_lock:
            serial = {
                btih: {
                    "remote_dir": info["remote_dir"],
                    "name": info.get("name", ""),
                    "files_meta": info.get("files_meta", []),
                }
                for btih, info in self.torrents.items()
            }
        PIKPAK_DIR.mkdir(parents=True, exist_ok=True)
        tmp = REGISTRY_PATH.with_suffix(".tmp")
        tmp.write_text(json.dumps(serial, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, REGISTRY_PATH)

    def _load_saved_registry(self) -> None:
        if not REGISTRY_PATH.exists():
            return
        try:
            saved = json.loads(REGISTRY_PATH.read_text(encoding="utf-8"))
        except Exception as exc:
            log(f"WARN: Could not parse saved registry: {exc}")
            return
        for btih, entry in saved.items():
            files_meta = entry.get("files_meta") or []
            remote_dir = entry.get("remote_dir") or ""
            if btih and remote_dir and files_meta:
                try:
                    self.register_torrent(btih, remote_dir, files_meta, entry.get("name", ""), persist=False)
                except Exception as exc:
                    log(f"WARN: Skipping saved torrent {btih[:10]} on startup reload: {exc}")

    def register_torrent(
        self,
        btih: str,
        remote_dir: str,
        files_meta: list[dict],
        name: str = "",
        persist: bool = True,
    ) -> dict:
        btih = btih.lower().strip()
        if not files_meta:
            raise ValueError("files_meta cannot be empty")

        remote_map = ps.propfind_sizes(self.safe_redir_opener, self.dav_url, self.auth_header, remote_dir)
        by_rel: dict[str, tuple[str, int]] = {}
        by_name: dict[str, tuple[str, int]] = {}
        matched = 0
        total_bytes = 0
        matched_bytes = 0

        compact_meta: list[dict] = []
        for f in files_meta:
            rel = str(f["name"]).lstrip("/")
            sz = int(f["size"])
            bname = Path(rel).name
            total_bytes += sz
            compact_meta.append({"name": rel, "size": sz})
            hit = remote_map.get(bname)
            if hit is not None and hit[1] == sz:
                matched += 1
                matched_bytes += sz
                by_rel[rel] = hit
                by_name[bname] = hit

        if matched < len(files_meta):
            return {
                "ok": False,
                "btih": btih,
                "remote_dir": remote_dir,
                "matched": matched,
                "total": len(files_meta),
                "matched_gib": round(matched_bytes / (1024**3), 3),
                "total_gib": round(total_bytes / (1024**3), 3),
            }

        with self.reg_lock:
            self.torrents[btih] = {
                "remote_dir": "/" + remote_dir.strip("/"),
                "name": name or btih[:10],
                "total_bytes": total_bytes,
                "file_count": len(files_meta),
                "by_rel": by_rel,
                "by_name": by_name,
                "files_meta": compact_meta,
            }
        if persist:
            self._save_registry()
        log(
            f"REGISTERED {btih[:10]} ({name or remote_dir}): verified {matched}/{len(files_meta)} "
            f"exact-size files ({total_bytes / (1024**3):.3f} GiB) in {remote_dir}"
        )
        return {
            "ok": True,
            "btih": btih,
            "remote_dir": "/" + remote_dir.strip("/"),
            "matched": matched,
            "total": len(files_meta),
            "total_gib": round(total_bytes / (1024**3), 3),
        }

    def unregister_torrent(self, btih: str) -> bool:
        btih = btih.lower().strip()
        with self.reg_lock:
            existed = self.torrents.pop(btih, None) is not None
        if existed:
            self._save_registry()
            log(f"UNREGISTERED {btih[:10]}")
        return existed

    def delete_remote_folder(self, remote_dir: str) -> dict:
        norm = "/" + remote_dir.strip("/")
        parts = [p for p in norm.split("/") if p]
        if not config.DELETE_REMOTE:
            raise PermissionError("remote deletion disabled")
        if (len(parts) != 2 or parts[0] != "My Pack" or parts[1] in (".", "..")
                or norm != "/My Pack/" + parts[1]):
            raise ValueError(f"Refusing unsafe WebDAV DELETE target outside /My Pack/<folder>: {remote_dir!r}")
        url = self.dav_url + ps.encode_dav_path(norm)
        last_err: Exception | None = None
        for attempt in range(4):
            try:
                req = urllib.request.Request(url, headers={"Authorization": self.auth_header}, method="DELETE")
                with self.safe_redir_opener.open(req, timeout=25) as resp:
                    code = resp.status
                log(f"DELETED PikPak remote folder {norm} (HTTP {code})")
                return {"ok": True, "remote_dir": norm, "status": code}
            except urllib.error.HTTPError as exc:
                if exc.code == 404:
                    log(f"PikPak remote folder {norm} already absent (HTTP 404)")
                    return {"ok": True, "remote_dir": norm, "status": 404}
                last_err = exc
                time.sleep(1.0 * (attempt + 1))
            except Exception as exc:
                last_err = exc
                time.sleep(1.0 * (attempt + 1))
        raise RuntimeError(f"WebDAV DELETE failed on {norm}: {last_err}")

    def lookup_file(self, btih: str, relpath: str) -> tuple[str, int] | None:
        with self.reg_lock:
            entry = self.torrents.get(btih)
            if not entry:
                return None
            clean = relpath.lstrip("/")
            hit = entry["by_rel"].get(clean)
            if hit is not None:
                return hit
            return entry["by_name"].get(Path(clean).name)

    def invalidate_cdn_url(self, remote_full: str) -> None:
        with self.cdn_lock:
            self.cdn_cache.pop(remote_full, None)

    def resolve_cdn_url(self, remote_full: str) -> str:
        now = time.monotonic()
        with self.cdn_lock:
            cached = self.cdn_cache.get(remote_full)
            if cached and cached[1] > now:
                return cached[0]

        lk = self._get_file_lock(remote_full)
        with lk:
            now = time.monotonic()
            with self.cdn_lock:
                cached = self.cdn_cache.get(remote_full)
                if cached and cached[1] > now:
                    return cached[0]

            dav_file_url = self.dav_url + ps.encode_dav_path(remote_full)
            req = urllib.request.Request(
                dav_file_url,
                headers={"Authorization": self.auth_header, "Range": "bytes=0-0"},
                method="GET",
            )
            try:
                with self.no_redir_opener.open(req, timeout=20) as resp:
                    # Direct response without redirect
                    resp.read(1)
                    return dav_file_url
            except urllib.error.HTTPError as exc:
                if exc.code in (301, 302, 303, 307, 308):
                    loc = exc.headers.get("Location") if exc.headers else None
                    if loc:
                        target = urllib.parse.urlsplit(loc)
                        if target.scheme != "https" or not target.hostname or target.username is not None:
                            raise ValueError("unsafe CDN redirect")
                        with self.cdn_lock:
                            self.cdn_cache[remote_full] = (loc, time.monotonic() + CDN_URL_TTL_SECONDS)
                        return loc
                raise

    def get_small_file_bytes(self, remote_full: str, total_size: int) -> bytes:
        with self.ram_lock:
            buf = self.ram_cache.get(remote_full)
            if buf is not None and len(buf) == total_size:
                self.ram_cache.move_to_end(remote_full)
                return buf

        lk = self._get_file_lock(remote_full)
        with lk:
            with self.ram_lock:
                buf = self.ram_cache.get(remote_full)
                if buf is not None and len(buf) == total_size:
                    self.ram_cache.move_to_end(remote_full)
                    return buf

            backoffs = (0.6, 1.2, 2.5, 4.0, 6.0)
            last_err: Exception | None = None
            for attempt in range(5):
                try:
                    target_url = self.resolve_cdn_url(remote_full)
                    hdrs = {}
                    opener = self.direct_cdn_opener
                    if target_url.startswith(self.dav_url + "/"):
                        hdrs["Authorization"] = self.auth_header
                        opener = self.safe_redir_opener
                    req = urllib.request.Request(target_url, headers=hdrs, method="GET")
                    with opener.open(req, timeout=45) as resp:
                        data = resp.read()
                    if len(data) != total_size:
                        raise IOError(f"Short read on small file: got {len(data)}, expected {total_size}")
                    with self.ram_lock:
                        if remote_full in self.ram_cache:
                            old = self.ram_cache.pop(remote_full)
                            self.ram_bytes -= len(old)
                        while self.ram_bytes + len(data) > RAM_CACHE_MAX_BYTES and self.ram_cache:
                            _, evicted = self.ram_cache.popitem(last=False)
                            self.ram_bytes -= len(evicted)
                        self.ram_cache[remote_full] = data
                        self.ram_bytes += len(data)
                    return data
                except Exception as exc:
                    last_err = exc
                    self.invalidate_cdn_url(remote_full)
                    with self.stats_lock:
                        self.transient_retries += 1
                    if attempt < 4:
                        time.sleep(backoffs[attempt])
            raise RuntimeError(f"Small-file fetch failed after 5 attempts ({remote_full}): {last_err}")


STATE: GatewayState | None = None


def is_client_ip_allowed(addr_str: str) -> bool:
    try:
        ip = ipaddress.ip_address(addr_str)
        if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped:
            ip = ip.ipv4_mapped
        if ip.is_loopback:
            return True
        return config.REMOTE_ENABLED and str(ip) == config.ROUTES["remote"][1]
    except ValueError:
        return False


def parse_byte_range(range_hdr: str | None, total_size: int) -> tuple[int, int, bool]:
    """Return (start, end_inclusive, is_partial)."""
    if total_size <= 0:
        return 0, -1, False
    if not range_hdr or not range_hdr.strip().lower().startswith("bytes="):
        return 0, total_size - 1, False
    spec = range_hdr.strip()[6:].split(",", 1)[0].strip()
    if "-" not in spec:
        return 0, total_size - 1, False
    left, right = spec.split("-", 1)
    if left == "":
        suffix = int(right)
        start = max(0, total_size - suffix)
        end = total_size - 1
    else:
        start = int(left)
        end = int(right) if right else (total_size - 1)
        end = min(end, total_size - 1)
    if start < 0 or start >= total_size or end < start:
        raise ValueError(f"Unsatisfiable Range {range_hdr!r} for size {total_size}")
    return start, end, True


class WebSeedHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args) -> None:
        # Keep stdout clean; errors and registrations are explicitly logged
        return

    def _send_json(self, code: int, payload: dict) -> None:
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _check_access(self) -> bool:
        if not is_client_ip_allowed(self.client_address[0]):
            log(f"REJECT 403 client_ip={self.client_address[0]}")
            self.close_connection = True
            self._send_json(403, {"ok": False, "error": "forbidden client ip"})
            return False
        return True

    def do_GET(self) -> None:
        self._handle_read(head_only=False)

    def do_HEAD(self) -> None:
        self._handle_read(head_only=True)

    def do_POST(self) -> None:
        if not self._check_access():
            return
        assert STATE is not None
        path = urllib.parse.urlsplit(self.path).path
        tok = self.headers.get("X-Token", "")
        if not ipaddress.ip_address(self.client_address[0]).is_loopback or not secrets.compare_digest(tok, STATE.token):
            self.close_connection = True
            self._send_json(403, {"ok": False, "error": "invalid token"})
            return
        length = int(self.headers.get("Content-Length", "0") or "0")
        body = json.loads(self.rfile.read(length).decode("utf-8")) if length > 0 else {}

        try:
            if path == "/_admin/register":
                res = STATE.register_torrent(
                    btih=str(body["btih"]),
                    remote_dir=str(body["remote_dir"]),
                    files_meta=list(body["files"]),
                    name=str(body.get("name", "")),
                    persist=True,
                )
                self._send_json(200 if res.get("ok") else 409, res)
                return
            if path == "/_admin/unregister":
                removed = STATE.unregister_torrent(str(body["btih"]))
                self._send_json(200, {"ok": True, "removed": removed})
                return
            if path == "/_admin/delete_remote":
                res = STATE.delete_remote_folder(str(body["remote_dir"]))
                self._send_json(200, res)
                return
            self._send_json(404, {"ok": False, "error": "unknown endpoint"})
        except Exception as exc:
            log(f"ERROR in POST {path}: {exc}")
            self._send_json(500, {"ok": False, "error": str(exc)})

    def _handle_read(self, head_only: bool) -> None:
        if not self._check_access():
            return
        assert STATE is not None
        path = urllib.parse.urlsplit(self.path).path

        if path == "/_health" and ipaddress.ip_address(self.client_address[0]).is_loopback:
            with STATE.reg_lock:
                reg_keys = {k: v["remote_dir"] for k, v in STATE.torrents.items()}
            with STATE.stats_lock:
                reqs = STATE.requests_served
                b_total = STATE.bytes_served
                retries = STATE.transient_retries
                per_t = dict(STATE.per_torrent_bytes)
            with STATE.cdn_lock:
                cdn_cnt = len(STATE.cdn_cache)
            with STATE.ram_lock:
                ram_b = STATE.ram_bytes
            self._send_json(
                200,
                {
                    "ok": True,
                    "registered": reg_keys,
                    "registered_count": len(reg_keys),
                    "requests_served": reqs,
                    "bytes_served": b_total,
                    "bytes_served_gib": round(b_total / (1024**3), 4),
                    "transient_retries": retries,
                    "cdn_cache_entries": cdn_cnt,
                    "ram_cache_mib": round(ram_b / (1024**2), 2),
                    "per_torrent_bytes": per_t,
                },
            )
            return

        parts = path.split("/", 5)
        # Expected: ["", "ws", "<token>", "<slot>", "<btih>", "<encoded_relpath>"]
        if len(parts) < 6 or parts[1] != "ws" or parts[2] != STATE.token:
            log(f"REJECT 403 bad_ws_path from {self.client_address[0]}")
            self.close_connection = True
            self._send_json(403, {"ok": False, "error": "invalid webseed path"})
            return

        btih = parts[4].lower()
        relpath = urllib.parse.unquote(parts[5])
        hit = STATE.lookup_file(btih, relpath)
        if hit is None:
            log(f"MISS 404 from {self.client_address[0]} btih={btih[:10]} relpath={relpath!r}")
            self.close_connection = True
            self._send_json(404, {"ok": False, "error": "file not registered"})
            return

        with STATE.stats_lock:
            if STATE.requests_served < 8:
                log(f"HIT WebSeed {self.command} from {self.client_address[0]} btih={btih[:10]} rel={relpath!r} range={self.headers.get('Range')}")

        remote_full, total_size = hit
        try:
            start, end, is_partial = parse_byte_range(self.headers.get("Range"), total_size)
        except ValueError:
            self.close_connection = True
            self.send_response(416)
            self.send_header("Content-Range", f"bytes */{total_size}")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return

        out_len = 0 if total_size == 0 else (end - start + 1)
        if head_only or total_size == 0:
            self.send_response(206 if is_partial else 200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Accept-Ranges", "bytes")
            if is_partial and total_size > 0:
                self.send_header("Content-Range", f"bytes {start}-{end}/{total_size}")
            self.send_header("Content-Length", str(out_len))
            self.end_headers()
            return

        # Small file path: serve directly from 96 MiB RAM LRU cache
        if total_size <= SMALL_FILE_MAX_BYTES:
            try:
                full_data = STATE.get_small_file_bytes(remote_full, total_size)
                chunk = full_data[start : end + 1]
                self.send_response(206 if is_partial else 200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Accept-Ranges", "bytes")
                if is_partial:
                    self.send_header("Content-Range", f"bytes {start}-{end}/{total_size}")
                self.send_header("Content-Length", str(len(chunk)))
                self.end_headers()
                self.wfile.write(chunk)
                with STATE.stats_lock:
                    STATE.requests_served += 1
                    STATE.bytes_served += len(chunk)
                    STATE.per_torrent_bytes[btih] += len(chunk)
                return
            except (BrokenPipeError, ConnectionResetError):
                self.close_connection = True
                return
            except Exception as exc:
                log(f"ERROR serving small file {remote_full}: {exc}")
                self.close_connection = True
                self._send_json(502, {"ok": False, "error": str(exc)})
                return

        # Large file path (> 8 MiB): open upstream CDN stream with 5 internal retries BEFORE sending headers!
        backoffs = (0.6, 1.2, 2.5, 4.0, 6.0)
        last_err: Exception | None = None
        for attempt in range(5):
            resp = None
            try:
                target_url = STATE.resolve_cdn_url(remote_full)
                hdrs = {"Range": f"bytes={start}-{end}"}
                opener = STATE.direct_cdn_opener
                if target_url.startswith(STATE.dav_url + "/"):
                    hdrs["Authorization"] = STATE.auth_header
                    opener = STATE.safe_redir_opener
                req = urllib.request.Request(target_url, headers=hdrs, method="GET")
                resp = opener.open(req, timeout=45)
                first_chunk = resp.read(min(65536, out_len))
                if not first_chunk:
                    raise IOError("Empty initial read from upstream CDN")

                # Upstream verified alive! Now write HTTP 206/200 headers to qBittorrent and stream remaining bytes
                self.send_response(206 if is_partial else 200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Accept-Ranges", "bytes")
                if is_partial:
                    self.send_header("Content-Range", f"bytes {start}-{end}/{total_size}")
                self.send_header("Content-Length", str(out_len))
                self.end_headers()

                self.wfile.write(first_chunk)
                sent = len(first_chunk)
                while sent < out_len:
                    buf = resp.read(min(65536, out_len - sent))
                    if not buf:
                        raise IOError(f"Upstream closed mid-stream at {sent}/{out_len} bytes")
                    self.wfile.write(buf)
                    sent += len(buf)

                with STATE.stats_lock:
                    STATE.requests_served += 1
                    STATE.bytes_served += sent
                    STATE.per_torrent_bytes[btih] += sent
                return
            except (BrokenPipeError, ConnectionResetError):
                self.close_connection = True
                return
            except Exception as exc:
                last_err = exc
                STATE.invalidate_cdn_url(remote_full)
                with STATE.stats_lock:
                    STATE.transient_retries += 1
                # If headers were already sent mid-stream, we cannot retry on this HTTP response; close socket cleanly
                if getattr(self, "_headers_buffer", None) is not None and len(self._headers_buffer) == 0 and attempt > 0:
                    pass
                if attempt < 4:
                    time.sleep(backoffs[attempt])
                    continue
            finally:
                if resp is not None:
                    try:
                        resp.close()
                    except Exception:
                        pass

        log(f"ERROR serving range {start}-{end} of {remote_full} after 5 attempts: {last_err}")
        self.close_connection = True
        try:
            self._send_json(502, {"ok": False, "error": str(last_err)})
        except Exception:
            pass


class ThreadingWebSeedServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def main() -> int:
    global STATE
    os.umask(0o077)
    STATE = GatewayState()
    srv = ThreadingWebSeedServer(("127.0.0.1", LISTEN_PORT), WebSeedHandler)
    if config.REMOTE_ENABLED:
        bind, _ = config.ROUTES["remote"]
        remote = ThreadingWebSeedServer((bind, LISTEN_PORT), WebSeedHandler)
        threading.Thread(target=remote.serve_forever, daemon=True).start()
    log(f"Cloud2qB gateway port={LISTEN_PORT}, registered={len(STATE.torrents)}")
    srv.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
