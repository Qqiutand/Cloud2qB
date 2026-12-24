#!/usr/bin/env python3
"""Cloud2qB rescue scheduler. Hot feedback is the default."""

from __future__ import annotations

import argparse
import fcntl
import gzip
import functools
from concurrent.futures import ThreadPoolExecutor
import cloud2qb_config as config
import pikpak_supplement as ps
import relay_policy as policy
import relay_b2 as b2
import relay_history as history
import relay_flow as flow
import relay_delivery as delivery
import relay_rolling as rolling
import relay_baidu as bd
import relay_broker as broker
import relay_supply as supply
import relay_capture as capture
import relay_ai_review as ai_review
import shutil
from relay_policy import GIB, MIB, planned
from tools import relay_batch as batch
import csv
import datetime
import http.cookiejar
import ipaddress
import json
import os
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ARCHIVE_DIR = config.WORKSPACE
PIKPAK_DIR = config.STATE_DIR
TORRENTS_DIR = config.TORRENTS_DIR
LOCAL_DATA_DIR = str(config.DATA_DIR)
MANIFEST_TSV = PIKPAK_DIR / "manifest.tsv"
TRIAGE_CACHE = config.TRIAGE_CACHE
RETIRED_FILE = TORRENTS_DIR / "retired_hashes.txt"

RELAY_STATE_PATH = PIKPAK_DIR / "relay_state.json"
COOLDOWN_PATH = PIKPAK_DIR / "probe_cooldown.json"
BONUS_SLOTS_PATH = PIKPAK_DIR / "bonus_slots.json"
LEDGER_JSONL = PIKPAK_DIR / "rescue_ledger.jsonl"
LEDGER_MD = PIKPAK_DIR / "rescue_ledger.md"
HISTORY_MD = ARCHIVE_DIR / "RESCUED_HISTORY.md"
RELAY_LOG = PIKPAK_DIR / "auto_relay.log"

TOKEN_PATH = config.TOKEN_PATH
LOCAL_WEBSEED_HOST = "127.0.0.1:18088"
WEBSEED_ADMIN_BASE = "http://" + LOCAL_WEBSEED_HOST

OPEN_TRACKERS = [
    "udp://tracker.opentrackr.org:1337/announce",
    "https://tracker.opentrackr.org:443/announce",
    "udp://open.stealth.si:80/announce",
    "udp://exodus.desync.com:6969/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://open.demonii.com:1337/announce",
]


def log(msg: str) -> None:
    ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{ts}] {msg}"
    print(line, flush=True)
    try:
        RELAY_LOG.parent.mkdir(parents=True, exist_ok=True)
        with RELAY_LOG.open("a", encoding="utf-8") as fh:
            fh.write(line + "\n")
    except OSError:
        pass


class QbtApi:
    def __init__(
        self,
        base_url: str,
        username: str,
        password: str,
        label: str,
        save_dir: str,
        ws_host: str,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self.label = label
        self.save_dir = save_dir
        self.ws_host = ws_host
        self.cj = http.cookiejar.CookieJar()
        self.op = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            urllib.request.HTTPCookieProcessor(self.cj),
        )
        self._login()

    def _hdr(self) -> dict[str, str]:
        return {"Referer": self.base_url, "Origin": self.base_url}

    def _login(self) -> None:
        data = urllib.parse.urlencode(
            {"username": self.username, "password": self.password}
        ).encode("utf-8")
        req = urllib.request.Request(
            f"{self.base_url}/api/v2/auth/login",
            data=data,
            headers=self._hdr(),
            method="POST",
        )
        with self.op.open(req, timeout=8) as resp:
            if resp.status != 204 and resp.read().strip() != b"Ok.":
                raise PermissionError(self.label + " login failed")

    def get_json(self, path: str) -> object:
        req = urllib.request.Request(
            f"{self.base_url}{path}", headers=self._hdr(), method="GET"
        )
        with self.op.open(req, timeout=15) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def get_bytes(self, path: str) -> bytes:
        req = urllib.request.Request(
            f"{self.base_url}{path}", headers=self._hdr(), method="GET"
        )
        with self.op.open(req, timeout=20) as resp:
            return resp.read()

    def post_form(self, path: str, params: dict[str, str]) -> None:
        data = urllib.parse.urlencode(params).encode("utf-8")
        req = urllib.request.Request(
            f"{self.base_url}{path}", data=data, headers=self._hdr(), method="POST"
        )
        with self.op.open(req, timeout=15) as resp:
            resp.read()

    def torrents(self) -> dict[str, dict]:
        items = self.get_json("/api/v2/torrents/info")
        if not isinstance(items, list):
            raise ValueError("invalid torrents response")
        return {str(t["hash"]).lower(): t for t in items}

    def files(self, btih: str) -> list[dict]:
        res = self.get_json(f"/api/v2/torrents/files?hash={btih}")
        return res if isinstance(res, list) else []

    def piece_size(self, h):
        size = int(self.get_json(f"/api/v2/torrents/properties?hash={h}")["piece_size"])
        if size <= 0:
            raise RuntimeError("missing piece size")
        return size

    def piece_availability(self, btih: str) -> list[int]:
        res = self.get_json(f"/api/v2/torrents/pieceAvailability?hash={btih}")
        return res if isinstance(res, list) else []

    def peers(self, btih: str) -> dict[str, dict]:
        res = self.get_json(f"/api/v2/sync/torrentPeers?hash={btih}")
        if isinstance(res, dict) and isinstance(res.get("peers"), dict):
            return res["peers"]
        raise ValueError("invalid peer snapshot")

    def webseeds(self, btih: str) -> list[str]:
        res = self.get_json(f"/api/v2/torrents/webseeds?hash={btih}")
        if isinstance(res, list):
            return [str(x.get("url", "")) for x in res if isinstance(x, dict)]
        return []

    def add_magnet(self, btih: str, name: str, category: str = "pikpak_relay") -> None:
        tr_q = "".join(f"&tr={urllib.parse.quote(tr, safe='')}" for tr in OPEN_TRACKERS)
        magnet = f"magnet:?xt=urn:btih:{btih}&dn={urllib.parse.quote(name)}{tr_q}"
        self.post_form(
            "/api/v2/torrents/add",
            {
                "urls": magnet,
                "stopCondition": "MetadataReceived",
                "autoTMM": "false",
                "savepath": self.save_dir,
                "category": category,
            },
        )

    def add_torrent_bytes(
        self, raw_torrent: bytes, filename: str, category: str = "pikpak_relay"
    ) -> None:
        boundary = "----PikPakRelayBoundary778899"
        parts = [
            f'--{boundary}\r\nContent-Disposition: form-data; name="stopped"\r\n\r\ntrue\r\n'.encode(),
            f'--{boundary}\r\nContent-Disposition: form-data; name="autoTMM"\r\n\r\nfalse\r\n'.encode(),
            f'--{boundary}\r\nContent-Disposition: form-data; name="savepath"\r\n\r\n{self.save_dir}\r\n'.encode(),
            f'--{boundary}\r\nContent-Disposition: form-data; name="category"\r\n\r\n{category}\r\n'.encode(),
            (
                f'--{boundary}\r\nContent-Disposition: form-data; name="torrents"; filename="{filename}"\r\n'
                f"Content-Type: application/x-bittorrent\r\n\r\n"
            ).encode()
            + raw_torrent
            + b"\r\n",
            f"--{boundary}--\r\n".encode(),
        ]
        req = urllib.request.Request(
            f"{self.base_url}/api/v2/torrents/add",
            data=b"".join(parts),
            headers={
                **self._hdr(),
                "Content-Type": f"multipart/form-data; boundary={boundary}",
            },
            method="POST",
        )
        with self.op.open(req, timeout=20) as resp:
            resp.read()

    def set_file_prio(self, btih: str, ids: list[int], prio: int) -> None:
        if not ids:
            return
        for i in range(0, len(ids), 400):
            chunk = ids[i : i + 400]
            self.post_form(
                "/api/v2/torrents/filePrio",
                {
                    "hash": btih,
                    "id": "|".join(str(x) for x in chunk),
                    "priority": str(prio),
                },
            )

    def add_webseeds(self, btih: str, urls: list[str]) -> None:
        existing = set(self.webseeds(btih))
        missing = [u for u in urls if u not in existing]
        if missing:
            self.post_form(
                "/api/v2/torrents/addWebSeeds",
                {"hash": btih, "urls": "|".join(missing)},
            )

    def action(self, h, action):
        self.post_form("/api/v2/torrents/" + action, {"hashes": h})

    def force_start(self, h, value: bool = True):
        self.post_form(
            "/api/v2/torrents/setForceStart",
            {"hashes": h, "value": "true" if value else "false"},
        )
    def delete(self, h, files):
        self.post_form(
            "/api/v2/torrents/delete", {"hashes": h, "deleteFiles": str(files).lower()}
        )


def connect_local() -> QbtApi:
    creds = config.qb_credentials("local")
    return QbtApi(creds["url"], creds["username"], creds["password"], "local",
                  LOCAL_DATA_DIR, LOCAL_WEBSEED_HOST)


def try_connect_remote() -> QbtApi | None:
    if not config.REMOTE_ENABLED:
        return None
    creds = config.qb_credentials("remote")
    bind_ip, _ = config.ROUTES["remote"]
    try:
        return QbtApi(creds["url"], creds["username"], creds["password"], "remote",
                      str(config.REMOTE_DATA_DIR), f"{bind_ip}:18088")
    except Exception as exc:
        log(f"WARN: {config.name('remote')} unavailable: {type(exc).__name__}")
        return None


def webseed_admin_post(path: str, payload: dict) -> tuple[int, dict]:
    tok = TOKEN_PATH.read_text(encoding="utf-8").strip()
    op = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    raw = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        f"{WEBSEED_ADMIN_BASE}{path}",
        data=raw,
        headers={"Content-Type": "application/json", "X-Token": tok},
        method="POST",
    )
    try:
        with op.open(req, timeout=45) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(body)
        except Exception:
            return exc.code, {"ok": False, "error": body}


def webseed_health() -> dict:
    op = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with op.open(f"{WEBSEED_ADMIN_BASE}/_health", timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


def mask_ip(ip_str: str) -> str:
    clean = ip_str.strip().strip("[]")
    try:
        ip = ipaddress.ip_address(clean)
        if isinstance(ip, ipaddress.IPv6Address) and not ip.ipv4_mapped:
            net = ipaddress.IPv6Network((ip, 48), strict=False)
            return f"{net.network_address}/48"
        v4 = (
            ip.ipv4_mapped
            if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped
            else ip
        )
        parts = str(v4).split(".")
        return f"{parts[0]}.{parts[1]}.{parts[2]}.x"
    except ValueError:
        return "?"


def load_retired_hashes() -> set[str]:
    out: set[str] = set()
    if RETIRED_FILE.exists():
        for ln in RETIRED_FILE.read_text(
            encoding="utf-8", errors="replace"
        ).splitlines():
            h = ln.split("#", 1)[0].strip().lower()
            if len(h) == 40:
                out.add(h)
    return out


def append_retired_hash(btih: str, reason: str) -> None:
    btih = btih.lower().strip()
    if btih in load_retired_hashes():
        return
    ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    RETIRED_FILE.parent.mkdir(parents=True, exist_ok=True)
    with RETIRED_FILE.open("a", encoding="utf-8") as fh:
        fh.write(f"{btih}  # {ts} {reason}\n")


def folder_key_from_torrent_name(name: str) -> str:
    n = name.strip()
    base = n[:-8] if n.endswith(".torrent") else n
    if base.startswith(("r_", "s_", "f_", "sm_")):
        parts = base.split("_")
        if len(parts) >= 2:
            return parts[1]
    return base


MODE_B = "B 小批量合并"
MODE_A = "A 边下边传"


def save_json(path, value):
    # Includes raw peer IPs in relay_state and the private per-run record.
    with tempfile.NamedTemporaryFile(
        mode="w", dir=path.parent, delete=False, encoding="utf-8"
    ) as tmp:
        json.dump(value, tmp, ensure_ascii=False, indent=2)
    os.replace(tmp.name, path)


def record_high_peers(a, samples=None, reason="进行中"):
    # Deliberately not part of the public ledger or RESCUED_HISTORY.md.
    if not a.get("started_ts") or not policy.valid_hash(a["btih"]):
        return
    high = {
        ip: v
        for ip, v in a.get("volunteers", {}).items()
        if v.get("max_prog", 0) >= 0.7 and v.get("first_prog", 1) < 1
    }
    if not high:
        return
    path = PIKPAK_DIR / "private_peers"
    path.mkdir(mode=0o700, exist_ok=True)
    if path.is_symlink():
        raise ValueError("unexpected private directory")
    path.chmod(0o700)
    stamp = datetime.datetime.now().astimezone().isoformat(timespec="seconds")
    peers = []
    for ip, rec in high.items():
        if samples is not None:
            visible = [
                (m, p)
                for m, ps in samples.items()
                for p in ps.values()
                if policy.peer_ip(p) == ip
                and policy.legitimate(p)
                and p.get("progress", 0) > 0
            ]
            rec["online_now"] = bool(visible)
            if visible:
                rec["seen_at"] = stamp
                rec["last_progress"] = max(p["progress"] for _, p in visible)
                rec["seen_on"] = sorted({m for m, _ in visible})
                rec["client"] = str(visible[0][1].get("client") or "")[:80]
        peers.append(
            dict(
                ip=ip,
                client=rec.get("client"),
                first_progress=rec["first_prog"],
                highest_progress=rec["max_prog"],
                last_progress=rec.get("last_progress"),
                last_seen=rec.get("seen_at"),
                last_machines=rec.get("seen_on", []),
                online_at_last_poll=rec.get("online_now"),
                uploaded_bytes=rec.get("uploaded", 0),
                eat_bps=rec.get("eat_bps"),
                buyer=rec.get("buyer"),
                supply_seconds=rec.get("supply_seconds"),
                attributed_100=bool(rec.get("graduated_ts")),
                attributed_ts=rec.get("graduated_ts"),
                stable_5min=rec.get("online_since") is not None
                and a.get("last_sample", 0) - rec["online_since"] >= 300,
            )
        )
    name = f"{a['btih']}_{int(a['started_ts'] * 1000)}.json"
    save_json(
        path / name,
        dict(
            run_id=f"{a['btih']}:{a['started_ts']}",
            btih=a["btih"],
            name=a["name"],
            machines=a["machines"],
            updated_at=stamp,
            status=reason,
            peers=sorted(peers, key=lambda p: -p["highest_progress"]),
        ),
    )


def catalog_files():
    return tuple(
        (p, p.stat().st_mtime_ns)
        for p in sorted(TORRENTS_DIR.glob("annas_torrents_*.json.gz"))
    )


@functools.lru_cache(maxsize=1)
def anna_index(files):
    # Use the unfiltered AA catalog for provenance: retired and rejected
    # torrents must remain traceable even when ineligible for a new probe.
    index = {}
    for path, _ in files:
        with gzip.open(path) as f:
            for r in json.load(f):
                index[r["btih"].lower()] = dict(
                    name=r["display_name"],
                    source=r["group_name"],
                    num_files=r["num_files"],
                    is_metadata=r["is_metadata"],
                    catalog=path.name,
                    group=r.get("top_level_group_name"),
                    added=r.get("added_to_torrents_list_at"),
                    data_bytes=r.get("data_size"),
                    torrent_url=r.get("url"),
                    magnet=r.get("magnet_link"),
                )
    return index


def origin(h, index):
    h = h.lower()
    if not policy.valid_hash(h):
        return {}
    meta = index.get(h, {})
    # Never attach a different torrent's magnet, even for identical filenames.
    raw = meta.get("magnet") or ""
    parsed = urllib.parse.urlsplit(raw)
    xt = urllib.parse.parse_qs(parsed.query).get("xt", [])
    valid = parsed.scheme == "magnet" and [
        v.lower() for v in xt if v.lower().startswith("urn:btih:")
    ] == ["urn:btih:" + h]
    url = meta.get("torrent_url") or ""
    if urllib.parse.urlsplit(url).scheme != "https":
        url = None
    return dict(
        anna_catalog=meta.get("catalog"),
        anna_name=meta.get("name"),
        anna_group=meta.get("group"),
        anna_collection=meta.get("source"),
        anna_added_date=meta.get("added"),
        anna_file_count=meta.get("num_files"),
        anna_data_bytes=meta.get("data_bytes"),
        anna_torrent_url=url,
        magnet_link=raw if valid else "magnet:?xt=urn:btih:" + h,
        magnet_source="anna_catalog" if valid else "derived_from_btih",
    )


def origin_cell(row):
    if not row.get("magnet_link"):
        return "未匹配"
    link = row["magnet_link"].replace("|", "%7C")
    label = (
        "原始磁链" if row.get("magnet_source") == "anna_catalog" else "按哈希生成的磁链"
    )
    parts = []
    if row.get("anna_catalog"):
        parts.append(f"{row['anna_group']} / {row['anna_collection']}")
        if row.get("anna_torrent_url"):
            url = row["anna_torrent_url"].replace("|", "%7C")
            parts.append(f"[{row['anna_name']}](<{url}>)")
    else:
        parts.append("目录未匹配")
    parts.append(f"[{label}](<{link}>)")
    if row.get("remote_dir"):
        parts.append(row["remote_dir"])
    return "<br>".join(parts)


@functools.lru_cache(maxsize=1)
def catalog(stamps, bd_hashes=()):
    # Fall back to the optional catalog when a row lacks a file count.
    index = anna_index(catalog_files())
    rows = []
    if MANIFEST_TSV.exists():
        with MANIFEST_TSV.open() as f:
            rows.extend(csv.DictReader(f, delimiter="\t"))
    # The imported manifest owns its numeric folders. Other catalogs can
    # contain unrelated f_123, s_123 and r_123 hashes under the very same key.
    owners = {}
    for row in rows:
        key = folder_key_from_torrent_name(row["name"])
        owners.setdefault(key, set()).add(row["btih"].lower())
    if TRIAGE_CACHE.exists():
        rows.extend(json.loads(TRIAGE_CACHE.read_text())["rows"])
    out, denied = {}, set()
    for r in rows:
        h = r["btih"].lower()
        meta = index.get(h, {})
        owner = owners.get(folder_key_from_torrent_name(r["name"]))
        if owner and h not in owner and h not in bd_hashes:
            continue
        if not policy.valid_hash(h) or policy.forbidden(r) or policy.forbidden(meta):
            denied.add(h)
            continue
        count = int(
            meta.get("num_files") or r.get("num_files") or r.get("file_count") or 0
        )
        if not count:
            continue
        out[h] = dict(
            btih=h,
            name=r["name"],
            source=r.get("source", ""),
            num_files=count,
            size_gb=float(r.get("size_gb") or r.get("data_size_gb") or 0),
            live_seeders=int(r.get("live_seeders") or 0),
            live_leechers=int(r.get("live_leechers") or 0),
        )
    return {h: r for h, r in out.items() if h not in denied}


def candidates():
    return catalog_for_discovery(bd.settings())


def catalog_for_discovery(readers):
    return catalog(
        (
            catalog_files(),
            *(
                p.stat().st_mtime_ns if p.exists() else None
                for p in (MANIFEST_TSV, TRIAGE_CACHE)
            ),
        ),
        tuple(sorted(bd.authorized_hashes(readers))),
    )


def dav_auth():
    _, user, password = ps.load_webdav_defaults()
    if not (user and password):
        raise RuntimeError("WebDAV credentials unavailable")
    return ps.make_auth_header(user, password)


def refresh_triage_cache(max_age=7200):
    """Opt-in HTTPS feed. A bad refresh never replaces the last usable snapshot."""
    if not config.TRIAGE_URL:
        return False
    try:
        if TRIAGE_CACHE.exists() and time.time() - TRIAGE_CACHE.stat().st_mtime < max_age:
            return False
        request = urllib.request.Request(config.TRIAGE_URL, headers={"User-Agent": "Cloud2qB/1"})
        limit = 32 * MIB
        with bd.direct().open(request, timeout=15) as response:
            raw = response.read(limit + 1)
        if len(raw) > limit:
            return False
        rows = json.loads(raw).get("rows")
        if not isinstance(rows, list) or not rows:
            return False
        for row in rows:
            if (not isinstance(row, dict) or not isinstance(row.get("name"), str)
                    or not isinstance(row.get("btih"), str) or not policy.valid_hash(row["btih"].lower())):
                return False
            for field in ("live_seeders", "live_leechers", "num_files", "file_count"):
                if int(row.get(field) or 0) < 0:
                    return False
            float(row.get("size_gb") or row.get("data_size_gb") or 0)
        TRIAGE_CACHE.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        history.atomic(TRIAGE_CACHE, raw)
        return True
    except (OSError, TypeError, ValueError, AttributeError, OverflowError) as exc:
        log(f"TRIAGE unavailable: {type(exc).__name__}")
        return False


def discover_mypack_candidates(excluded, cooldowns):
    refresh_triage_cache()
    raw = ps.webdav_propfind_children(
        ps.build_webdav_opener(None), ps.DEFAULT_WEBDAV_URL, dav_auth(), "/My Pack"
    )
    paths = {
        p
        for p in raw
        if Path(p).parent == Path("/My Pack")
        and not policy.forbidden({"remote_dir": p})
    }
    skip = excluded | config.PROTECTED_HASHES | load_retired_hashes()
    result = []
    readers = bd.settings()
    try:
        if readers.get("auto_sync") and readers.get("torrent_files"):
            ready = supply.SupplyManager().ready(readers)
        else:
            ready = bd.available(readers)
    except (OSError, ValueError, bd.ET.ParseError) as exc:
        log(f'BD inventory unavailable: {type(exc).__name__}')
        ready = set()
    for h, row in catalog_for_discovery(readers).items():
        if h in skip or cooldowns.get(h, 0) > time.time() or row["live_seeders"] >= 6:
            continue
        # Explicit BTIH routing wins over a potentially ambiguous numeric PikPak alias.
        if h in readers.get('allowed_hashes', ()):
            if h in ready and bd.permitted(h, row, readers):
                result.append(dict(row, remote_dir=bd.remote_dir_for(h, readers), cloud_source=bd.SOURCE))
            continue
        matched_pp = False
        for folder in (folder_key_from_torrent_name(row["name"]), row["name"]):
            remote = "/My Pack/" + folder
            if remote in paths:
                result.append(dict(row, remote_dir=remote))
                matched_pp = True
                break
        if not matched_pp and h in ready and bd.permitted(h, row, readers):
            result.append(dict(row, remote_dir=bd.remote_dir_for(h, readers), cloud_source=bd.SOURCE))
    return sorted(
        result,
        key=lambda r: (
            r["live_seeders"],
            -r["live_leechers"],
            r["size_gb"],
        ),
    )


def check_folder(a):
    if bd.enabled(a):
        bd.validate(a)
        return
    folder = a["remote_dir"]
    if (
        not policy.valid_hash(a["btih"])
        or Path(folder).parent != Path("/My Pack")
        or folder != "/My Pack/" + Path(folder).name
        or Path(folder).name in ("", ".", "..")
        or Path(folder).name not in (folder_key_from_torrent_name(a["name"]), a["name"])
        or policy.forbidden(a)
    ):
        raise ValueError("refusing unverified cloud folder")


def register(a, files, *, use_gateway=False):
    check_folder(a)
    if bd.enabled(a):
        # Partial directories are intentional: only complete, exact-size books are eligible.
        books = bd.inventory(a, files)
        a['books'] = books
        a['book_indexes'] = [f['index'] for f in files if Path(f['name']).stem.lower() in books
                             and books[Path(f['name']).stem.lower()] == f['size']]
        return bool(books)
    # The existing registration API verifies exact byte sizes by basename. Only
    # accept flat packs, where this is a one-to-one mapping with DAV paths.
    names = [f["name"] for f in files]
    if (
        not files
        or len(files) > 7000
        or len({Path(n).name for n in names}) != len(files)
        or any(not batch.safe_name(n) for n in names)
        or len({n.split("/")[0] for n in names}) != 1
    ):
        raise ValueError("not a flat multi-file pack")
    if not use_gateway and not config.DELETE_REMOTE:
        sizes = ps.propfind_sizes(ps.build_webdav_opener(None), ps.DEFAULT_WEBDAV_URL,
                                  dav_auth(), a["remote_dir"])
        if not sizes:
            raise RuntimeError("empty PROPFIND; not retiring")
        return all(sizes.get(Path(f["name"]).name, (None, None))[1] == f["size"] for f in files)
    code, res = webseed_admin_post(
        "/_admin/register",
        dict(btih=a["btih"], name=a["name"], remote_dir=a["remote_dir"], files=files),
    )
    if code == 200 and res.get("ok") and res.get("matched") == len(files):
        a["webseed_registered"] = True
        return True
    if res.get("total") == len(files) and 0 <= res.get("matched", -1) < len(files):
        return False
    raise RuntimeError(f"PROPFIND unavailable ({code}); not retiring")


class QuantifiedRelayDaemon:
    def __init__(self, prefer_a=False):
        self.prefer_a = prefer_a
        self.boot_ts = time.time()
        self.local = connect_local()
        self.remote = try_connect_remote()
        self.state = (
            json.loads(RELAY_STATE_PATH.read_text())
            if RELAY_STATE_PATH.exists()
            else dict(protected_hashes=[], active={}, probing={})
        )
        self.cooldowns = (
            json.loads(COOLDOWN_PATH.read_text()) if COOLDOWN_PATH.exists() else {}
        )
        self.active = self.state["active"]
        self.state.setdefault("retention_hold", False)
        self.probes = self.state["probing"]
        self.protected = set(self.state["protected_hashes"]) | config.PROTECTED_HASHES
        self.daily = self.state.setdefault("daily_pikpak_pulled_bytes", {})
        if "prior_downlink_bytes" not in self.state:
            # Legacy ledger predates exact daily counters. Round old GiB figures up.
            self.state["prior_downlink_bytes"] = sum(
                int((row["pikpak_pulled_gib"] + 0.005) * GIB) + 1
                for row in self.ledger_rows()
                if "pikpak_pulled_bytes" not in row
                and row.get("pikpak_pulled_gib", 0) > 0
            )
        self.jobs = {}
        self.ai_jobs = {}
        self.scans = {}
        self.pool = ThreadPoolExecutor(max_workers=8)
        self.dispatcher = rolling.Dispatcher(log)
        self.discover_after = 0
        self.supply_future = None
        self.capture_after = 0
        self.supply = supply.SupplyManager()
        self.supply_after = 0.0

    def save(self):
        self.state["protected_hashes"] = sorted(self.protected)
        self.daily.setdefault(datetime.date.today().isoformat(), 0)
        save_json(RELAY_STATE_PATH, self.state)

    def client(self, m):
        if m == "local":
            return self.local
        if m != "remote" or not self.remote:
            raise RuntimeError(f"{config.name('remote')} unavailable")
        return self.remote

    def owned(self, cli, h):
        t = cli.torrents()[h]
        if (
            h in self.protected
            or 'PINNED' in str(t.get('tags', '')).upper() or t.get('pinned')
            or t["category"] != "pikpak_relay"
            or t["save_path"] != cli.save_dir
            or t["download_path"] != cli.save_dir + "/.incomplete"
        ):
            raise RuntimeError(f"unmanaged torrent/path on {cli.label}")
        return t

    def local_disk(self):
        # One du invocation deduplicates inodes across both directory trees.
        lines = subprocess.check_output(
            ["du", "-s", "-B1", "--", LOCAL_DATA_DIR, str(PIKPAK_DIR)],
            text=True,
            timeout=15,
        ).splitlines()
        data, pikpak = (int(row.split()[0]) for row in lines)
        return data, pikpak

    def bonus_grants(self):
        """A grant can relax the slot count only; never relax disk limits."""
        try:
            if BONUS_SLOTS_PATH.is_symlink():
                return {}
            raw = json.loads(BONUS_SLOTS_PATH.read_text())
        except (OSError, ValueError):
            return {}
        if not isinstance(raw, dict):
            return {}
        grants = {}
        now = time.time()
        for role, entry in raw.items():
            if role not in ("local", "remote") or not isinstance(entry, dict):
                continue
            h = entry.get("hash")
            if (not isinstance(h, str) or not policy.valid_hash(h) or h in self.protected
                    or type(entry.get("granted")) not in (int, float) or not 0 < entry["granted"] <= now
                    or type(entry.get("max_age", 1)) not in (int, float)
                    or not 0 < entry.get("max_age", 1) <= policy.BONUS_MAX_AGE):
                continue
            _, updated = policy.bonus_slot(entry, h in self.active or h in self.probes, now)
            if updated:
                grants[role] = updated
        if grants != raw:
            save_json(BONUS_SLOTS_PATH, grants)
        return grants

    def bonus_pending(self):
        return {e["hash"] for m, e in self.bonus_grants().items()
                if e["hash"] not in self.active and (m == "local" or self.remote)}

    def bonus_slot(self, m, h=None):
        grant = self.bonus_grants().get(m)
        return int(bool(grant and grant["hash"] not in self.active and h in (None, grant["hash"])))

    def capacity(self, m, h=None):
        cli = self.client(m)
        slots, room = policy.capacity(
            m,
            cli.torrents(),
            self.active,
            self.probes,
            batch.home_free() if m == "remote" else None,
            self.protected,
            self.local_disk() if m == "local" else (0, 0),
        )
        if slots == 0 and self.bonus_slot(m, h):
            slots = 1
        elif slots < 0:
            # A live grant occupies its own slot. Don't stop servicing that job.
            granted = self.bonus_grants().get(m, {}).get("hash")
            if m in self.active.get(granted, {}).get("machines", ()):
                slots += 1
        return slots, room

    def guard_local(self):
        cost = policy.local_charge(
            self.local.torrents(), self.active, *self.local_disk()
        )
        if cost > policy.LOCAL_LIMIT:
            raise RuntimeError(
                f"local BT + WebDAV + reserved {cost / GIB:.3f} GiB exceeds 256 GiB; no new pull"
            )

    def initial_triage(self):
        # Protect existing complete torrents. Never adopt an unrelated download.
        local = self.local.torrents()
        for torrents in (local, self.remote.torrents() if self.remote else {}):
            for h, t in torrents.items():
                if (
                    h not in self.active
                    and h not in self.probes
                    and (
                        t["category"] == "meta_index"
                        or (
                            t["progress"] == 1
                            and t["size"] > 0
                            and t["completed"] >= t["size"]
                        )
                    )
                ):
                    self.protected.add(h)
        self.save()

    def cool(self, h, duration=None):
        span = policy.COOLDOWN if duration is None else duration
        self.cooldowns[h] = max(self.cooldowns.get(h, 0), time.time() + span)
        save_json(COOLDOWN_PATH, self.cooldowns)

    def reject(self, p, why, incomplete=False, cooldown_seconds=None):
        h = p["btih"]
        if h in self.local.torrents():
            t = self.owned(self.local, h)
            # Clean up content only if our probe created an exclusive directory under data/ or .incomplete/.
            root = t["content_path"]
            owned_root = p.get("bt_root") if p.get("bt_wanted") else p.get("probe_root")
            ours = (
                bool(owned_root)
                and owned_root == Path(root).name
                and (bool(p.get("bt_wanted")) or p.get("probe_file_idx") is not None)
                and Path(root).parent
                in (Path(LOCAL_DATA_DIR), Path(LOCAL_DATA_DIR) / ".incomplete")
                and Path(root).resolve() == Path(root)
                and not any(
                    k != h and x.get("content_path") == root
                    for k, x in self.local.torrents().items()
                )
            )
            self.local.delete(h, ours)
        if incomplete:
            append_retired_hash(h, "PIKPAK_INCOMPLETE " + p["name"])
        elif h not in load_retired_hashes():
            self.cool(h, cooldown_seconds)
        self.ledger(p, "拒绝·" + why)
        self.probes.pop(h, None)
        self.save()
        log(f"REJECT {h[:10]} {why}")

    def probe(self, p):
        if bd.enabled(p):
            bd.validate(p)
            if self.prefer_a:
                return  # never attach a gateway to an OpenList task
        h = p["btih"]
        now = time.time()
        if h not in self.local.torrents():
            # A failed add is not proof of missing data. Back off rather than retiring the hash.
            if now - p.get("add_attempt", p["added_ts"]) >= 300:
                p["add_attempt"] = now
                if (
                    h in candidates()
                    and h not in self.protected
                    and h not in load_retired_hashes()
                    and not policy.forbidden(p)
                ):
                    self.local.add_magnet(h, p["name"])
            return
        t = self.owned(self.local, h)
        if (
            h not in candidates()
            or policy.forbidden(p)
            or h in load_retired_hashes()
            or self.cooldowns.get(h, 0) > now
            or policy.forbidden(t)
        ):
            self.reject(p, "硬排除")
            return
        files = self.local.files(h) if t.get("pieces_num", 0) > 0 else []
        if not policy.metadata_ready(t, files):
            p.pop("meta_ready_ts", None)
            p.pop("zero_prio_set", None)
            p.pop("observations", None)
            if now - p.get("last_announce", p["added_ts"]) >= 900:
                p["last_announce"] = now
                log(
                    f"META {h[:10]} waiting {int(now - p['added_ts'])}s; retry announce, no timeout"
                )
                self.local.action(h, "reannounce")
            return
        if len(files) > 7000:
            self.reject(p, "文件过多")
            return
        if p.get("bt_wanted"):
            if p.get("bt_preparing"):
                self.start_probe_bt(p, files)
            p["bt_completed"] = t["completed"]
            p["bt_speed"] = t.get("dlspeed", 0)
        else:
            # Active low-footprint probing: select 1 single ~10MiB file at 1 KiB/s so libtorrent stays in
            # `forcedDL` (actively dialing all DHT/PeX/Tracker peers & seeds!) instead of `forcedUP` (deaf/blind).
            probe_idx = p.get("probe_file_idx")
            if probe_idx is None or not any(f["index"] == probe_idx for f in files):
                big = [f for f in files if f["size"] >= 8 * MIB]
                chosen = min(big, key=lambda f: f["size"]) if big else max(files, key=lambda f: f["size"])
                probe_idx = chosen["index"]
            active_prios = {f["index"] for f in files if f["priority"]}
            if not p.get("zero_prio_set") or p.get("probe_file_idx") != probe_idx or active_prios != {probe_idx}:
                zeros = [f["index"] for f in files if f["index"] != probe_idx and f["priority"]]
                if zeros:
                    self.local.set_file_prio(h, zeros, 0)
                if probe_idx not in active_prios:
                    self.local.set_file_prio(h, [probe_idx], 1)
                self.local.post_form("/api/v2/torrents/setDownloadLimit", {"hashes": h, "limit": "1024"})
                root_name = Path(t["content_path"]).name
                # Only claim probe_root if no other torrent shares it and directory didn't pre-exist with data
                base = Path(LOCAL_DATA_DIR)
                shared = any(
                    k != h and Path(x.get("content_path", "")).name == root_name
                    for k, x in self.local.torrents().items()
                )
                probe_root = p.get("probe_root") or (
                    root_name
                    if (
                        root_name
                        and root_name not in (".", "..")
                        and not shared
                        and not any((d / root_name).exists() for d in (base, base / ".incomplete"))
                    )
                    else None
                )
                p.update(
                    zero_prio_set=True,
                    probe_file_idx=probe_idx,
                    probe_root=probe_root,
                    meta_ready_ts=p.get("meta_ready_ts") or time.time(),
                    observations=[],
                )
                sz = next((f["size"] for f in files if f["index"] == probe_idx), 0)
                log(
                    f"META {h[:10]} ready files={len(files)}; active-probe file={probe_idx} ({sz / MIB:.1f} MiB @ 1 KiB/s)"
                )
                self.local.force_start(h)
                self.save()
                return
        if t.get("state") in ("queuedDL", "queuedUP"):
            self.local.force_start(h)
        if not p.get("metadata_file"):
            history.archive(PIKPAK_DIR, self.local, p, self.capacity("local")[1])
            self.save()
        peers = self.local.peers(h)
        for peer in peers.values():
            if policy.legitimate(peer) and peer["progress"] > 0:
                ip = policy.peer_ip(peer)
                if policy.waiting(peer):
                    if ip not in p.setdefault("first_seen", {}):
                        p["last_join"] = now
                    p["seen_waiter"] = True
                    if ip.startswith(policy.EDU):
                        p["seen_edu"] = True
                p.setdefault("first_seen", {}).setdefault(ip, peer["progress"])
        if now >= p.get("next_scan", 0):
            p["next_scan"] = now + flow.INTERVAL
            evidence = flow.observe_swarm(
                p.setdefault("observations", []),
                now,
                peers.values(),
                t["num_seeds"],
                self.local.piece_availability(h),
            )
            p["persistent_gaps"] = len(evidence["common"]) if evidence else 0
            p["missing_before"] = evidence["missing"] if evidence else None
        swarm = policy.snapshot(peers.values(), t["num_seeds"])
        p.update(
            swarm=swarm,
            torrent_size_bytes=planned(files),
            start_situation=swarm["summary"],
            start_seed_count=swarm["seeds"],
        )
        classic_qualified = swarm["real"] >= 2 and swarm["cn"] >= 1
        stalled_cluster = (
            swarm["real"] >= 3
            and len(swarm["progress"]) >= 3
            and swarm["progress"][2] >= 0.70
        )
        ai_candidate = classic_qualified or stalled_cluster or (
            swarm["real"] >= 1
            and (
                swarm["cn6"] >= 1
                or swarm["cn"] >= 1
                or swarm["seeds"] == 0
                or (
                    swarm["seeds"] <= 3
                    and swarm["progress"]
                    and swarm["progress"][0] >= 0.85
                )
            )
        )
        if ai_candidate and ai_review.load_deepseek_config() and now - p.get("last_probe_frame_ts", 0) >= 20:
            p["last_probe_frame_ts"] = now
            try:
                pa_snap = self.local.piece_availability(h)
            except Exception:
                pa_snap = []
            p.setdefault("probe_frames", []).append(
                ai_review.capture_frame(
                    "local",
                    t,
                    peers,
                    pa_snap,
                    needed=p.get("persistent_gaps"),
                    now=now,
                )
            )
            del p["probe_frames"][:-5]
        observed = now - p["meta_ready_ts"] >= policy.PROBE_SECONDS
        if not p.get("bt_wanted") and classic_qualified and now >= p.get("bt_retry", 0):
            p["bt_retry"] = now + 15
            if any(
                policy.legitimate(x) and x.get("progress", 0) > 0
                for x in peers.values()
            ):
                hosts = policy.bt_hosts(p, self.bt_space(p))
                if hosts == ["local"]:
                    self.start_probe_bt(p, files)
        # Check the optional asynchronous admission review.
        ai_jobs = getattr(self, "ai_jobs", None)
        if ai_jobs is not None and ("admit", h) in ai_jobs:
            fut = ai_jobs[("admit", h)]
            if not fut.done():
                return
            del ai_jobs[("admit", h)]
            try:
                res = fut.result()
            except Exception as exc:
                res = dict(ok=False, decision="rescue", priority="normal", reason=str(exc), elapsed=0, stage="admit")
            p.setdefault("ai_reviews", []).append(res)
            log(
                f"AI-ADMIT {h[:10]} decision={res['decision']} prio={res.get('priority')} ({res.get('elapsed')}s) {res.get('reason')}"
            )
            if res.get("ok") and res["decision"] == "skip":
                self.reject(p, f"AI审核跳过·{res.get('reason', '')[:24]}")
                return
            if res.get("ok") and res["decision"] == "wait":
                p["ai_admit_retry"] = now + 90
                return
            if res.get("ok") and res["decision"] == "rescue":
                p["ai_admit_verdict"] = "rescue"
                p["ai_priority"] = res.get("priority", "normal")
            elif bd.enabled(p):
                p['ai_admit_retry'] = now + 90
                return
            elif classic_qualified:
                p["ai_admit_verdict"] = "rescue"
            self.save()
        if not observed:
            return
        if ai_candidate and p.get("ai_admit_verdict") != "rescue":
            if (
                ai_jobs is not None
                and ai_review.load_deepseek_config() is not None
                and now >= p.get("ai_admit_retry", 0)
                and p.get("probe_frames")
            ):
                ai_jobs[("admit", h)] = self.pool.submit(
                    ai_review.review_admit,
                    p["name"],
                    h,
                    p["torrent_size_bytes"] / GIB,
                    list(p["probe_frames"]),
                )
                return
            if not classic_qualified:
                if policy.probe_expired(p, now):
                    self.reject(p, "观察期满无足够等待者·快速轮换", cooldown_seconds=policy.COOLDOWN)
                return
        if not ai_candidate:
            # Rotate quiet probes quickly.
            if policy.probe_expired(p, now):
                quiet_cd = 2 * 3600 if not p.get("seen_waiter") else policy.COOLDOWN
                self.reject(p, "观察期满无足够等待者·快速轮换", cooldown_seconds=quiet_cd)
            return
        return p, files, peers

    def start_probe_bt(self, p, files):
        h = p["btih"]
        cli = self.local
        t = self.owned(cli, h)
        if not p.get("bt_wanted"):
            slots, room = self.capacity("local", h)
            probe_idx = p.get("probe_file_idx")
            if slots <= 0 or not room or any(f["priority"] and f["index"] != probe_idx for f in files):
                return
            root = Path(t["content_path"]).name
            base = Path(LOCAL_DATA_DIR)
            if (
                not root
                or root in (".", "..")
                or t["completed"]
                or any(
                    not batch.safe_name(f["name"]) or f["name"].split("/")[0] != root
                    for f in files
                )
                or any(
                    (d / root).exists() or (d / root).is_symlink()
                    for d in (base, base / ".incomplete")
                )
                or any(
                    k != h and Path(x.get("content_path", "")).name == root
                    for k, x in cli.torrents().items()
                )
            ):
                return
            size = cli.piece_size(h)
            pa = cli.piece_availability(h)
            if not pa or not max(pa):
                return
            sentinel, plans = b2.bt_plan(files, pa, size, {"local": room})
            if not plans:
                return
            rows = plans["local"]
            p.update(
                bt_root=root,
                bt_wanted=b2.selection_bytes(rows, size),
                bt_preparing=True,
                bt_ids=[f["index"] for f in rows],
                bt_sentinel=sentinel,
                bt_started=time.time(),
            )
            self.save()
        self.guard_local()
        cli.post_form("/api/v2/torrents/setDownloadLimit", {"hashes": h, "limit": "0"})
        cli.set_file_prio(h, p["bt_ids"], 1)
        if {f["index"] for f in cli.files(h) if f["priority"]} != set(p["bt_ids"]):
            raise RuntimeError("waiting for BT priorities")
        cli.force_start(h)
        p["bt_preparing"] = False
        self.save()
        log(
            f"BT-FIRST probe {h[:10]} {p['bt_wanted'] / GIB:.3f} GiB, sentinel={p['bt_sentinel']}, DAV=off"
        )

    def bt_space(self, p):
        space = {}
        for m in ("local", "remote"):
            if m == "remote" and (not self.remote or p["btih"] in self.remote.torrents()):
                continue
            slots, budget = self.capacity(m, p["btih"])
            if m == "local" and p.get("bt_wanted"):
                space[m] = (1, budget + p["bt_wanted"])
            elif slots > 0 and budget:
                space[m] = (slots, budget)
        return space

    def admit(self, p, files, peers):
        h = p["btih"]
        classic_ok = p["swarm"]["real"] >= 2 and p["swarm"]["cn"] >= 1
        if not classic_ok and p.get("ai_admit_verdict") != "rescue":
            raise RuntimeError("no qualifying probe")
        if bd.enabled(p):
            if self.prefer_a or p.get('inventory_retry', 0) > time.time():
                return
            if ai_review.load_deepseek_config() and not any(
                r.get('stage') == 'admit' and r.get('ok') and r.get('decision') == 'rescue'
                for r in p.get('ai_reviews', ())
            ):
                p.pop('ai_admit_verdict', None)
                return
            p['inventory_retry'] = time.time() + 120
        if any(a["remote_dir"] == p["remote_dir"] for a in self.active.values()):
            self.reject(p, "同一云目录已在救")
            return
        space = self.bt_space(p)
        machines = policy.bt_hosts(p, space)
        if not machines:
            return  # keep waiting rather than rejecting a qualified probe
        if not register(p, files, use_gateway=self.prefer_a):
            if bd.enabled(p):
                log(f'BD {h[:10]} no matching books; pending inventory refresh')
                return
            self.reject(p, "云端文件不完整", True)
            return
        availability = self.local.piece_availability(h)
        piece_size = self.local.piece_size(h)
        budgets = {m: space[m][1] for m in machines}
        if self.prefer_a:
            sentinel, plans = policy.make_plan(
                files, availability, p["swarm"]["fast"], budgets, piece_size=piece_size
            )
        else:
            sentinel, plans = b2.bt_plan(
                files, availability, piece_size, budgets, sentinel=p.get("bt_sentinel")
            )
        plans = {m: v for m, v in plans.items() if v}
        if not plans or sentinel is None:
            if p.pop("webseed_registered", False):
                webseed_admin_post("/_admin/unregister", {"btih": h})
            # No capacity or safe sentinel yet: do not delete an ongoing BT download.
            return
        a = dict(
            p,
            plans=plans,
            machines=list(plans),
            sentinel_idx=sentinel,
            window=15,
            fast=p["swarm"]["fast"],
            started_ts=time.time(),
            download_mode=MODE_A if self.prefer_a else b2.MODE,
            preparing=True,
        )
        if not self.prefer_a:
            a["b2_selected"] = {
                m: b2.selection_bytes(rows, piece_size) for m, rows in plans.items()
            }
            a["reintroduced_ids"] = []
            a["bt_first_ts"] = time.time()
            a["initial_priority"] = None
            a["evidence"] = {"local": a.pop("observations", [])}
        policy.initialize(a, {"local": peers}, time.time())
        try:
            t_start = self.local.torrents().get(h, {})
            start_frame = ai_review.capture_frame(
                a["machines"][0],
                t_start,
                peers,
                availability,
                needed=a.get("persistent_gaps"),
                now=a["started_ts"],
            )
            a["start_frame"] = start_frame
            a["start_snapshot"] = ai_review.save_stage_snapshot(
                a,
                "start",
                "开始快照 START",
                start_frame,
                note=f"初始状态: {a['start_situation']}",
            )
            self.record_archive(a, "进行中")
        except Exception as exc:
            log(f"SNAP-START {h[:10]} {type(exc).__name__}")
        self.active[h] = a
        self.probes.pop(h)
        self.save()
        log(
            f"ADMIT {h[:10]} {a['machines']} fast={a['fast']} {a['start_situation']} plan={sum(map(planned, plans.values())) / GIB:.3f} GiB sentinel={sentinel}"
        )
        self.prepare(a)

    def step_probes(self):
        eligible = []
        for h, p in list(self.probes.items()):
            try:
                result = self.probe(p)
                if result:
                    eligible.append(result)
            except Exception as exc:
                log(f"PROBE {h[:10]} {exc}")
        pending = self.bonus_pending()
        for args in sorted(
            eligible,
            key=lambda x: (
                not x[0].get("persistent_gaps"),
                -x[0]["swarm"]["edu6"],
                -x[0]["swarm"]["cn6"],
                x[0]["torrent_size_bytes"],
            ),
        ):
            if not pending or args[0]["btih"] in pending:
                self.admit(*args)
        if len(self.probes) >= policy.MAX_PROBES or time.time() < self.discover_after:
            return
        self.discover_after = time.time() + 15
        slots = sum(
            max(0, n)
            for n, b in [self.capacity("local")]
            + ([self.capacity("remote")] if self.remote else [])
            if b
        )
        count = policy.MAX_PROBES - len(self.probes) if slots else 0
        if count <= 0:
            return
        excluded = (
            self.protected
            | set(self.active)
            | set(self.probes)
            | set(self.local.torrents())
        )
        if self.remote:
            excluded.update(self.remote.torrents())
        found = discover_mypack_candidates(excluded, self.cooldowns)
        found.sort(key=lambda row: row["btih"] not in pending)
        for p in found[:count]:
            h = p["btih"]
            if bd.enabled(p) and self.prefer_a:
                continue
            if bd.enabled(p):
                local_slots, room = self.capacity("local", h)
                probes = sum(not x.get('bt_wanted') for x in self.probes.values())
                if local_slots <= probes or room < 16 * MIB:
                    continue
            self.probes[h] = dict(p, added_ts=time.time())
            self.save()
            self.local.add_magnet(h, p["name"])
            log(f"PROBE {h[:10]} {p['name']}")

    def downlink_room(self):
        return b2.shared_remaining(
            self.daily,
            self.active,
            self.state["prior_downlink_bytes"],
            self.state.get("uncertain_downlink_bytes", 0) + capture.ledger()["reserved"],
        )

    def account(self, a, n, source=None):
        if n <= 0:
            return
        day = datetime.date.today().isoformat()
        if (source == bd.SOURCE) if source is not None else bd.enabled(a):
            daily = self.state.setdefault('daily_baidu_pulled_bytes', {})
            daily[day] = daily.get(day, 0) + n
            a['baidu_pulled_bytes'] = a.get('baidu_pulled_bytes', 0) + n
            self.save()
            self.ledger(a, '进行中')
            log(f"BD-PULL {a['btih'][:10]} read={n}")
            return
        self.daily[day] = self.daily.get(day, 0) + n
        a["pulled_bytes"] = a.get("pulled_bytes", 0) + n
        self.save()
        self.ledger(a, "进行中")
        log(
            f"{a['btih'][:10]} PikPak +{n / MIB:.2f} MiB，今天已拉 {self.daily[day] / 1e9:.3f} GB"
        )

    def ledger(self, a, reason):
        a["last_ledger_ts"] = time.time()
        day = datetime.date.today().isoformat()
        rows = self.ledger_rows()
        run = f"{a['btih']}:{a.get('started_ts', a.get('added_ts'))}"
        records = a.get("volunteers", {})
        attrs = [
            f"{mask_ip(ip)} ({v['first_prog']:.3%} → 100%, {v['uploaded'] / MIB:.2f} MiB)"
            for ip, v in records.items()
            if v.get("graduated_ts")
        ]
        freed = {m: a.get("released", {}).get(m, 0) / GIB for m in ("local", "remote")}
        entry = dict(
            run_id=run,
            metadata_file=a.get("metadata_file"),
            bt_started_at=history.stamp(a.get("bt_started", a.get("bt_first_ts"))),
            metadata_ready_at=history.stamp(a.get("meta_ready_ts")),
            metadata_archived_at=history.stamp(a.get("metadata_archived_ts")),
            probe_added_at=history.stamp(a.get("added_ts")),
            timestamp=datetime.datetime.now().isoformat(timespec="seconds"),
            machines="+".join(map(config.name, a.get("machines", ["local"]))),
            btih=a["btih"],
            name=a["name"],
            remote_dir=a["remote_dir"],
            start_situation=a.get("start_situation", "-"),
            start_seed_count=a.get("start_seed_count"),
            download_mode=a.get("download_mode", "-"),
            torrent_size_gib=a.get("torrent_size_bytes", 0) / GIB,
            pikpak_pulled_bytes=a.get("pulled_bytes", 0),
            pikpak_pulled_gib=a.get("pulled_bytes", 0) / GIB,
            daily_pikpak_pulled_bytes=self.daily.get(day, 0),
            cloud_source=a.get('cloud_source', 'pikpak'),
            baidu_pulled_bytes=a.get('baidu_pulled_bytes', 0),
            daily_baidu_pulled_bytes=getattr(self, 'state', {}).get('daily_baidu_pulled_bytes', {}).get(day, 0),
            uploaded_by_ip_gib=sum(v.get("uploaded", 0) for v in records.values())
            / GIB,
            new_100_count=len(attrs),
            attributed_peers=attrs,
            stable_100=a.get("stable", 0),
            feedback={
                m: {
                    k: v.get(k)
                    for k in (
                        "action",
                        "leaders",
                        "leader",
                        "velocity",
                        "eta_seconds",
                        "needed",
                        "eta",
                        "last_cost",
                        "last_injected",
                        "response_bytes",
                        "debt",
                        "served",
                        "accepted",
                        "verified",
                    )
                }
                for m, v in a.get("flows", {}).items()
            },
            active_buyers=sum(
                b["kind"] == "active" for b in a.get("buyers", {}).values()
            ),
            slow_buyers=sum(b["kind"] == "slow" for b in a.get("buyers", {}).values()),
            trial_seconds=a.get("trial_seconds", 0),
            initial_priority=a.get("initial_priority", a.get("rescue_priority")),
            rescue_priority=a.get("rescue_priority"),
            stalled_leaders=a.get("stalled_leaders"),
            seeded_assist=a.get("seeded_assist"),
            common_needed=a.get("common_needed"),
            missing_pieces_before=a.get("missing_before"),
            reintroduced_pieces=len(a["reintroduced_ids"])
            if "reintroduced_ids" in a
            else None,
            reintroduced_piece_ids=a.get("reintroduced_ids"),
            b2_since=a.get("b2_since"),
            external_coverage=b2.recovery(a, time.time()),
            coverage_observed_at=a.get("coverage_sample", {}).get("time"),
            fallback_batches=a.get("fallback_batches", 0),
            last_network=a.get("last_network", {}),
            uncertain_downlink_bytes=a.get("uncertain_bytes", 0),
            trial_bytes=a.get("trial_bytes", 0),
            trial_started_ts=a.get("trial_started_ts"),
            end_reason=reason,
            freed_gib=sum(freed.values()),
            freed_gib_by_machine=freed,
        )
        entry["started_at"] = datetime.datetime.fromtimestamp(
            a.get("started_ts", a.get("added_ts", time.time()))
        ).isoformat(timespec="seconds")
        entry["ended_at"] = None if reason == "进行中" else entry["timestamp"]
        entry["uploaded_by_ip_bytes"] = sum(
            v.get("uploaded", 0) for v in records.values()
        )
        entry["selected_file_bytes"] = {
            m: planned(items) for m, items in a.get("plans", {}).items()
        }
        entry["leader_progress"] = [
            dict(
                ip=mask_ip(ip),
                initial=v["first_prog"],
                highest=v["max_prog"],
                uploaded_bytes=v.get("uploaded", 0),
            )
            for ip, v in sorted(records.items(), key=lambda kv: -kv[1]["max_prog"])
            if 0.01 <= v["first_prog"] <= 0.999
        ][:3]
        previous = next((r for r in rows if r.get("run_id") == run), {})
        self.write_ledger(
            [r for r in rows if r.get("run_id") != run] + [{**previous, **entry}]
        )

    @staticmethod
    def ledger_rows():
        return (
            [
                json.loads(ln)
                for ln in LEDGER_JSONL.read_text().splitlines()
                if ln.strip()
            ]
            if LEDGER_JSONL.exists()
            else []
        )

    def write_ledger(self, rows):
        day = datetime.date.today().isoformat()
        index = anna_index(catalog_files())
        for row in rows:
            if (
                not row.get("anna_catalog")
                or row.get("magnet_source") != "anna_catalog"
            ):
                row.update(origin(row["btih"], index))
            if "started_at" not in row and row.get("run_id"):
                epoch = float(row["run_id"].split(":", 1)[1])
                row["started_at"] = datetime.datetime.fromtimestamp(epoch).isoformat(
                    timespec="seconds"
                )
                row["ended_at"] = (
                    None if row.get("end_reason") == "进行中" else row["timestamp"]
                )
        tmp = LEDGER_JSONL.with_suffix(".jsonl.tmp")
        tmp.write_text(
            "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows)
        )
        os.replace(tmp, LEDGER_JSONL)
        lines = [
            "# Cloud2qB 救种台账",
            "",
            f"[BD] 今日直连 {getattr(self, 'state', {}).get('daily_baidu_pulled_bytes', {}).get(day, 0) / 1e9:.3f} GB。",
            f"PikPak 今天已拉 {self.daily.get(day, 0) / 1e9:.3f} GB（{day}）；Cloud2qB 精确计量累计 {sum(self.daily.values()) / 1e9:.3f} GB。共用 4 TB，下行统计不代表官方余额。",
            "",
            "缺片与外部覆盖均为连接样本，并非全网结论。补回数仅计实际写入且经 qB 复核的不同稀缺片，不代表别人已经收到。旧任务仅统计 B2 启用后；— 表示无证据。",
            "",
            f"| 开始 → 结束或更新 | 机器 | 种子 / InfoHash | 安娜原种 / 磁链 / 云目录 | 开始情况 | 做种 | 反馈 η / 旧优先级 | 救前持续零可用片 | 云端补回片 | 外部已覆盖全部片 | 方式 | PikPak + 百度 / 总大小 GiB | 当日 PP + BD 累计 GB | 上传 GiB | 新增 100% | 结束原因 | 释放 {config.name('local')} / {config.name('remote')} GiB |",
            "|---|---|---|---|---|---:|---|---:|---:|---|---|---:|---:|---:|---|---|---:|",
        ]
        for r in reversed(rows):
            space = r.get("freed_gib_by_machine", {})
            cells = [
                (r["started_at"] + " → " if r.get("started_at") else "")
                + r["timestamp"],
                r["machines"],
                ('[BD] ' if bd.enabled(r) else '') + r["name"] + " / " + r["btih"],
                origin_cell(r),
                r["start_situation"],
                r.get("start_seed_count", "-"),
                (
                    ", ".join(
                        f"{config.name(m)}: {f.get('action')} η={(f.get('eta') or 0):.2f}"
                        for m, f in r.get("feedback", {}).items()
                    )
                )
                or " → ".join(
                    "—" if v is None else f"P{v}"
                    for v in (r.get("initial_priority"), r.get("rescue_priority"))
                ),
                r["missing_pieces_before"]
                if r.get("missing_pieces_before") is not None
                else "—",
                r["reintroduced_pieces"]
                if r.get("reintroduced_pieces") is not None
                else "—",
                {True: "是", False: "否", None: "未知"}[r.get("external_coverage")],
                r.get("download_mode", "-"),
                f"{r['pikpak_pulled_gib']:.3f} + {r.get('baidu_pulled_bytes', 0) / GIB:.3f} / {r['torrent_size_gib']:.3f}",
                f"{r['daily_pikpak_pulled_bytes'] / 1e9:.3f} + {r.get('daily_baidu_pulled_bytes', 0) / 1e9:.3f}"
                if "daily_pikpak_pulled_bytes" in r
                else "-",
                f"{r['uploaded_by_ip_gib']:.3f}",
                str(r["new_100_count"])
                + " "
                + "; ".join(r.get("attributed_peers", [])),
                r["end_reason"],
                f"{space['local']:.3f} / {space['remote']:.3f}"
                if space
                else f"旧记录合计 {r['freed_gib']:.3f}",
            ]
            lines.append(
                "| "
                + " | ".join(str(x).replace("|", "/").replace("\n", " ") for x in cells)
                + " |"
            )
        for path in (LEDGER_MD, HISTORY_MD):
            tmp = path.with_suffix(".md.tmp")
            link = "probe_history.md" if path == LEDGER_MD else "relay/probe_history.md"
            tmp.write_text(
                "\n".join([lines[0], "", f"[查看元数据与探测历史]({link})", *lines[1:]])
                + "\n"
            )
            os.replace(tmp, path)

    def record_archive(self, a, reason):
        try:
            records = a.get("volunteers", {})
            attrs = [
                f"{mask_ip(ip)} ({v['first_prog']:.2%} → 100%, {v['uploaded'] / MIB:.1f} MiB)"
                for ip, v in records.items()
                if v.get("graduated_ts")
            ]
            vols = [
                dict(
                    ip_mask=mask_ip(ip),
                    domestic=bool(v.get("domestic")),
                    client=v.get("client") or "-",
                    first_prog=float(v.get("first_prog", 0.0)),
                    max_prog=float(v.get("max_prog", 0.0)),
                    uploaded=int(v.get("uploaded", 0)),
                    graduated=bool(v.get("graduated_ts")),
                )
                for ip, v in sorted(
                    records.items(),
                    key=lambda kv: (-int(kv[1].get("uploaded", 0)), -float(kv[1].get("max_prog", 0))),
                )
                if v.get("uploaded", 0) > 0 or v.get("max_prog", 0) >= 0.05
            ]
            rel = a.get("released", {})
            now_iso = datetime.datetime.now().isoformat(timespec="seconds")
            started_iso = datetime.datetime.fromtimestamp(
                a.get("started_ts", a.get("added_ts", time.time()))
            ).isoformat(timespec="seconds")
            rec = dict(
                run_id=f"{a['btih']}:{a.get('started_ts', a.get('added_ts'))}",
                btih=a["btih"],
                name=a.get("name", a["btih"][:10]),
                machines="+".join(map(config.name, a.get("machines", ["local"]))),
                torrent_size_gib=a.get("torrent_size_bytes", 0) / GIB,
                started_at=started_iso,
                ended_at=None if reason == "进行中" else now_iso,
                end_reason=reason,
                start_situation=a.get("start_situation", "-"),
                start_seed_count=a.get("start_seed_count"),
                pikpak_pulled_gib=a.get("pulled_bytes", 0) / GIB,
                baidu_pulled_bytes=a.get('baidu_pulled_bytes', 0),
                cloud_source=a.get('cloud_source', 'pikpak'),
                uploaded_gib=sum(v.get("uploaded", 0) for v in records.values()) / GIB,
                freed_gib=sum(rel.values()) / GIB,
                freed_local_gib=rel.get("local", 0) / GIB,
                freed_remote_gib=rel.get("remote", 0) / GIB,
                attributed_peers=attrs,
                start_snapshot=a.get("start_snapshot"),
                start_frame=a.get("start_frame"),
                end_snapshot=a.get("end_snapshot"),
                ai_reviews=a.get("ai_reviews", []),
                volunteers_final=vols,
            )
            ai_review.upsert_archive_record(rec)
        except Exception as exc:
            log(f"ARCHIVE {a.get('btih', '')[:10]} {type(exc).__name__}: {exc}")

    def ai_pause_step(self, a, samples, torrents, now):
        ai_jobs = getattr(self, "ai_jobs", None)
        if ai_jobs is None:
            return None
        h = a["btih"]
        # Ensure already-running torrents also get a permanent start snapshot
        if not a.get("start_snapshot"):
            try:
                m0 = a["machines"][0]
                pa0 = self.client(m0).piece_availability(h)
                s_frame = ai_review.capture_frame(
                    m0,
                    torrents[m0],
                    samples[m0],
                    pa0,
                    needed=a.get("common_needed"),
                    pulled_bytes=a.get("pulled_bytes", 0),
                    total_uploaded_bytes=sum(v.get("uploaded", 0) for v in a.get("volunteers", {}).values()),
                    in_flight=sum(len(b.get("entries", {})) for b in a.get("hot_orders", {}).values()),
                    now=now,
                )
                a["start_frame"] = s_frame
                a["start_snapshot"] = ai_review.save_stage_snapshot(
                    a, "start", "开始快照 START", s_frame, note=f"初始状态: {a.get('start_situation', '-')}"
                )
                self.record_archive(a, "进行中")
            except Exception as exc:
                log(f"SNAP-START {h[:10]} {type(exc).__name__}")
        if not ai_review.load_deepseek_config():
            return None
        # Poll completed pause review future
        if ("pause", h) in ai_jobs:
            fut = ai_jobs[("pause", h)]
            if not fut.done():
                return None
            del ai_jobs[("pause", h)]
            try:
                res = fut.result()
            except Exception as exc:
                res = dict(ok=False, decision="continue", confidence=0.0, reason=str(exc), elapsed=0, stage="pause_10x0")
            a.setdefault("ai_reviews", []).append(res)
            log(
                f"AI-PAUSE {h[:10]} decision={res['decision']} conf={res.get('confidence', 0):.2f} ({res.get('elapsed')}s) {res.get('reason')}"
            )
            a["zero_frames"] = []
            self.record_archive(a, "进行中")
            if res.get("ok") and res["decision"] == "pause":
                short = str(res.get("reason") or "连续10帧零速")[:24]
                return f"放弃·AI审核暂停({short})"
            if (
                res.get("ok")
                and res["decision"] == "graduate"
                and (a.get("stable", 0) >= 2 or a.get("graduated_ready", 0) >= 2)
            ):
                return "毕业"
            a["ai_review_after"] = now + ai_review.AI_RETRY_COOLDOWN
            return None
        # Collect consecutive 0-speed snapshots every ZERO_FRAME_INTERVAL seconds
        if (
            now - a.get("started_ts", now) < 120
            or a.get("graduated_count", 0) >= 2
            or a.get("online", 0) >= 2
            or now - a.get("last_zero_sample_ts", 0) < ai_review.ZERO_FRAME_INTERVAL
        ):
            return None
        a["last_zero_sample_ts"] = now
        m0 = a["machines"][0]
        try:
            pa0 = self.client(m0).piece_availability(h)
        except Exception:
            pa0 = []
        frame = ai_review.capture_frame(
            m0,
            torrents[m0],
            samples[m0],
            pa0,
            needed=a.get("common_needed"),
            pulled_bytes=a.get("pulled_bytes", 0),
            total_uploaded_bytes=sum(v.get("uploaded", 0) for v in a.get("volunteers", {}).values()),
            in_flight=sum(len(b.get("entries", {})) for b in a.get("hot_orders", {}).values()),
            now=now,
        )
        if frame["legit_up_bps"] <= ai_review.ZERO_SPEED_THRESHOLD:
            # Never penalize 0-speed during post-restart warmup, or when waiters exist
            # and we are still actively pulling / under-supplied / near graduation with recent progress.
            if now - getattr(self, "boot_ts", 0) < 180:
                return None
            max_debt = max(
                (int(fl.get("debt", 0)) for fl in a.get("flows", {}).values()),
                default=0,
            )
            if frame["live_waiters"] > 0 and (
                frame["in_flight"] > 0
                or max_debt < 32 * MIB
                or (
                    frame["top_waiter_prog"] >= 0.95
                    and now - a.get("last_progress_ts", 0) < 600
                )
            ):
                if a.get("zero_frames"):
                    a["zero_frames"] = []
                return None
            frames = a.setdefault("zero_frames", [])
            frames.append(frame)
            del frames[: -ai_review.ZERO_FRAME_TARGET]
            if len(frames) in (5, ai_review.ZERO_FRAME_TARGET):
                log(
                    f"ZERO-SAMPLE {m0} {h[:10]} {len(frames)}/{ai_review.ZERO_FRAME_TARGET} "
                    f"waiters={frame['live_waiters']}(cn={frame['cn_waiters']}) up={ai_review.fmt_speed(frame['legit_up_bps'])}"
                )
            if (
                len(frames) >= ai_review.ZERO_FRAME_TARGET
                and now >= a.get("ai_review_after", 0)
                and ai_review.load_deepseek_config() is not None
            ):
                vols = [
                    dict(
                        ip_mask=mask_ip(ip),
                        domestic=bool(v.get("domestic")),
                        first_prog=float(v.get("first_prog", 0.0)),
                        max_prog=float(v.get("max_prog", 0.0)),
                        uploaded=int(v.get("uploaded", 0)),
                        client=v.get("client") or "-",
                    )
                    for ip, v in sorted(
                        a.get("volunteers", {}).items(),
                        key=lambda kv: (-int(kv[1].get("uploaded", 0)), -float(kv[1].get("max_prog", 0))),
                    )[:12]
                    if not v.get("cheater")
                ]
                ai_jobs[("pause", h)] = self.pool.submit(
                    ai_review.review_pause,
                    a.get("name", h[:10]),
                    h,
                    a.get("torrent_size_bytes", 0) / GIB,
                    list(frames),
                    vols,
                )
        else:
            if a.get("zero_frames"):
                a["zero_frames"] = []
        return None

    def finish(self, a):
        h = a["btih"]
        if hasattr(self, "dispatcher") and hasattr(self.dispatcher, "broker"):
            if not a.get("hot_orders"):
                self.dispatcher.broker.release_torrent(h)
        graduate = a["ending"] == "毕业"
        if bd.enabled(a) and (a.get('hot_orders') or (graduate and a.get('stable', 0) < 2)):
            raise RuntimeError('BD: pending orders or insufficient continuous graduation evidence')
        if graduate and a.get("stable", 0) < 2 and a.get("graduated_ready", 0) < 2:
            raise RuntimeError("missing graduation evidence")
        check_folder(a)
        # Capture permanent END snapshot PNG BEFORE deleting the torrent from qBittorrent!
        if not a.get("end_snapshot"):
            try:
                m0 = a["machines"][0]
                cli0 = self.client(m0)
                ts0 = cli0.torrents()
                if h in ts0:
                    peers0 = cli0.peers(h)
                    pa0 = cli0.piece_availability(h)
                    end_frame = ai_review.capture_frame(
                        m0,
                        ts0[h],
                        peers0,
                        pa0,
                        needed=a.get("common_needed"),
                        pulled_bytes=a.get("pulled_bytes", 0),
                        total_uploaded_bytes=sum(v.get("uploaded", 0) for v in a.get("volunteers", {}).values()),
                        in_flight=0,
                    )
                    a["end_snapshot"] = ai_review.save_stage_snapshot(
                        a,
                        "end",
                        f"结束快照 {a['ending']}",
                        end_frame,
                        note=f"结案原因: {a['ending']} | 已拉 {a.get('pulled_bytes', 0)/GIB:.3f} GiB | 累传 {sum(v.get('uploaded',0) for v in a.get('volunteers',{}).values())/GIB:.3f} GiB",
                    )
            except Exception as exc:
                log(f"SNAP-END {h[:10]} {type(exc).__name__}")
        for m in a["machines"]:
            cli = self.client(m)
            if h in cli.torrents():
                t = self.owned(cli, h)
                root = t["content_path"]
                if any(
                    k != h and other.get("content_path") == root
                    for k, other in cli.torrents().items()
                ):
                    raise RuntimeError("refusing to delete shared content directory")
                a.setdefault("roots", {})[m] = root
                a.setdefault("releasing", {})[m] = batch.run(
                    m, "usage", h, a["plans"][m], content_root=root
                )["bytes"]
                self.save()
                cli.delete(h, True)
                if h in cli.torrents():
                    return
            batch.run(m, "cleanup", h)
            if a.get("flows"):
                root = delivery.folder(h, m)
                if root.exists():
                    shutil.rmtree(root)
            retained = 0
            if m in a.get("roots", {}):
                retained = batch.run(
                    m, "usage", h, a["plans"][m], content_root=a["roots"][m]
                )["bytes"]
            a.setdefault("released", {})[m] = max(
                0, a.get("releasing", {}).get(m, 0) - retained
            )
            self.save()
        if graduate:
            if a.get("verified_folder") != a["remote_dir"]:
                raise RuntimeError("unverified DELETE")
            if config.DELETE_REMOTE and a.get("webseed_registered"):
                code, res = webseed_admin_post(
                    "/_admin/delete_remote", {"remote_dir": a["remote_dir"]}
                )
                if code != 200 or not res.get("ok"):
                    raise RuntimeError("cloud cleanup pending")
            append_retired_hash(h, "GRADUATED " + a["name"])
        else:
            self.cool(h)
        if a.get("webseed_registered"):
            webseed_admin_post("/_admin/unregister", {"btih": h})
        record_high_peers(a, reason=a["ending"])
        self.ledger(a, a["ending"])
        self.record_archive(a, a["ending"])
        log(
            f"FINISH {h[:10]} {a['ending']} stable={a['stable']} released={a['released']}"
        )
        for m in a["machines"]:
            getattr(self, "scans", {}).pop((h, m), None)
        del self.active[h]
        self.save()

    def expand(self, a):
        a.update(window=min(40, a["window"] + 5), last_expand_ts=time.time())
        self.save()
        log(f"EXPAND {a['btih'][:10]} PikPak window={a['window']}%")

    def samples(self, a):
        return {
            m: {
                key: p
                for key, p in self.client(m).peers(a["btih"]).items()
                if policy.peer_ip(p) not in config.ROUTES.get("remote", ())
            }
            for m in a["machines"]
        }

    def filter_flagged_peers(self, a, samples, now):
        """Exclude suspicious traffic from demand and uptake, even if qB bans fail."""
        records = a["volunteers"]
        clean = {}
        for machine, peers in samples.items():
            clean[machine] = {}
            flagged = {}
            for endpoint, peer in peers.items():
                ip = policy.peer_ip(peer)
                rec = records.get(ip, {})
                if not rec.get("cheater"):
                    clean[machine][endpoint] = peer
                    continue
                if "flagged_ts" not in rec:
                    rec["flagged_ts"] = now
                    log(f"PBH-FILTER {a['btih'][:10]} {mask_ip(ip)} reason={rec['cheater']}")
                if config.BAN_CHEATING_PEERS and "|" not in endpoint:
                    flagged.setdefault(ip, []).append(endpoint)

            # banPeers applies to the whole qB instance. Track each receiver
            # independently so a failure or a later arrival isn't lost.
            for ip, endpoints in flagged.items():
                rec = records[ip]
                if machine in rec.get("banned_on", {}) or now < rec.get("ban_retry", {}).get(machine, 0):
                    continue
                tag = f"{a['btih'][:10]} {config.name(machine)} {mask_ip(ip)}"
                try:
                    self.client(machine).post_form(
                        "/api/v2/transfer/banPeers", {"peers": "|".join(endpoints)}
                    )
                except Exception as exc:
                    rec.setdefault("ban_retry", {})[machine] = now + 60
                    log(f"PBH-BAN-FAILED {tag} {type(exc).__name__}")
                else:
                    rec.setdefault("banned_on", {})[machine] = now
                    rec.get("ban_retry", {}).pop(machine, None)
                    log(f"PBH-BAN {tag} reason={rec['cheater']}")
        return clean

    def scan(self, a, m, peers, now):
        h = a["btih"]
        key = (h, m)
        prior = self.scans.get(key, {})
        if now - prior.get("ts", -1000) < b2.SCAN:
            return
        self.scans[key] = dict(ts=now)
        cli = self.client(m)
        t = self.owned(cli, h)
        history = a.setdefault("evidence", {}).setdefault(m, [])
        if t["state"].startswith(("moving", "checking", "stopped")):
            history.clear()
            return
        pa = cli.piece_availability(h)
        states = cli.get_json("/api/v2/torrents/pieceStates?hash=" + h)
        if len(pa) != len(states) or len(pa) != t["pieces_num"]:
            history.clear()
            return
        result = b2.observe(history, now, peers, t["num_seeds"], pa)
        if result is None:
            a.pop("coverage_sample", None)
            return
        a["coverage_sample"] = dict(time=now, coverage=result["coverage"])
        priority = result["priority"]
        progress = max(
            p["progress"]
            for p in peers
            if policy.legitimate(p) and 0.01 <= p["progress"] < 1
        )
        targets = [
            i
            for i in b2.ranked(progress, pa, states, t["num_seeds"])
            if i in result["common"]
        ]
        if result["assist"]:
            targets = [i for i in targets if states[i] == 0]
        if len(a["machines"]) > 1:
            # Static ownership prevents duplicate DAV pulls even with different peer views.
            targets = [
                i for i in targets if i % len(a["machines"]) == a["machines"].index(m)
            ]
        if (
            a.get("rescue_priority") != priority
            or a.get("common_missing") != result["missing"]
        ):
            log(
                f"SCAN {m} {h[:10]} P{priority} zero={result['missing']} need={len(targets)} leader={progress:.3%}"
            )
        a.update(
            rescue_priority=priority,
            common_missing=result["missing"],
            stalled_leaders=result["stalled_leaders"],
            seeded_assist=result["assist"],
            common_needed=len(targets),
        )
        self.scans[key].update(
            progress=progress,
            availability=pa,
            states=states,
            targets=targets,
            piece_size=cli.piece_size(h),
            assist=result["assist"],
            priority=priority,
        )

    def enable_b2(self, a):
        # Drain already-issued whole-file jobs without reclassifying old pulls as verified B2 hits.
        if any(b.get("phase") for b in a.get("batches", {}).values()):
            return
        h = a["btih"]
        selected = {}
        for m, rows in a["plans"].items():
            cli = self.client(m)
            fs = {f["index"]: f for f in cli.files(h)}
            for row in rows:
                row["piece_range"] = fs[row["index"]]["piece_range"]
            selected[m] = b2.selection_bytes(rows, cli.piece_size(h))
        a.update(
            download_mode=b2.MODE,
            b2_selected=selected,
            b2_since=time.time(),
            reintroduced_ids=[],
            initial_priority=None,
            trial_ready=False,
        )
        self.save()
        self.ledger(a, "进行中")
        log(f"B2 {h[:10]} upgraded; historical baseline unknown")

    def reconnect(self, cli, a):
        # stop/recheck drops the swarm. Offer only peers already seen on this
        # specific torrent, without crediting them until qBittorrent sees them again.
        endpoints = []
        for ip, v in sorted(
            a["volunteers"].items(), key=lambda item: -item[1]["max_prog"]
        ):
            if (
                not (0.01 <= v["max_prog"] < 1 and v["first_prog"] <= 0.999)
                or not ipaddress.ip_address(ip).is_global
            ):
                continue
            for key in v.get("raw", {}):
                m, ep = key.split(":", 1)
                host, _, port = ep.rpartition(":")
                if (
                    m == cli.label
                    and host.strip("[]") == ip
                    and port.isdigit()
                    and 0 < int(port) <= 65535
                ):
                    endpoints.append(ep)
        if endpoints:
            cli.post_form(
                "/api/v2/torrents/addPeers",
                {"hashes": a["btih"], "peers": "|".join(dict.fromkeys(endpoints))},
            )

    def enable_bt_first(self, a):
        if any(b.get("phase") for b in a.get("batches", {}).values()):
            return
        h = a["btih"]
        cli = self.client(a["machines"][0])
        t = self.owned(cli, h)
        if t["state"].startswith(("moving", "checking")):
            return
        pa = cli.piece_availability(h)
        fs = cli.files(h)
        size = cli.piece_size(h)
        have = cli.get_json("/api/v2/torrents/pieceStates?hash=" + h)
        budgets = {m: self.capacity(m)[1] for m in a["machines"]}
        sentinel, plans = b2.bt_plan(
            fs, pa, size, budgets, a["plans"], a["sentinel_idx"], have
        )
        if set(plans) != set(a["machines"]):
            raise RuntimeError("incomplete BT selection")
        a.update(
            plans=plans,
            sentinel_idx=sentinel,
            bt_first_ts=time.time(),
            preparing=True,
            b2_selected={
                m: b2.selection_bytes(rows, size) for m, rows in plans.items()
            },
        )
        self.save()
        self.prepare(a)
        log(
            f"BT-FIRST {h[:10]} selected={sum(a['b2_selected'].values()) / GIB:.3f} GiB sentinel={sentinel}"
        )

    def collect_rolling(self, a, m, bank):
        h = a["btih"]
        state = a["flows"][m]
        pp_paid = bd_paid = pp_uncertain = bd_uncertain = 0
        completed = []
        for token, order in list(bank["entries"].items()):
            key = h, m, token
            f = self.jobs.get(key)
            if f is not None and not f.done():
                continue
            result = None
            if f is not None:
                try:
                    result = f.result()
                except Exception as exc:
                    log(f"SLOT {m} {h[:10]} interrupted {type(exc).__name__}")
            if result is None:
                result = rolling.recovered(h, m, order)
            completed.append((token, order, result))
        if not completed:
            return
        now = time.time()
        day = datetime.date.today().isoformat()
        delivered = set(a.get("reintroduced_ids", ()))
        for token, order, result in completed:
            rolling.settle(a, m, order, result, now)
            stats = result["network"]
            is_bd = bd.enabled(order) or bd.enabled(a)
            piece = order["job"]["piece"]
            useful_n = 0
            if (result["status"] == "verified" and result.get("accepted")
                    and result.get("served") and piece not in delivered):
                delivered.add(piece)
                useful_n = int(order["job"]["length"])
                field = "baidu_useful_bytes" if is_bd else "pikpak_useful_bytes"
                a[field] = a.get(field, 0) + useful_n
                daily = self.state.setdefault("daily_" + field, {})
                daily[day] = daily.get(day, 0) + useful_n
            if is_bd:
                bd_paid += stats["read_bytes"]
                bd_uncertain += stats["uncertain_bytes"]
            else:
                pp_paid += stats["read_bytes"]
                pp_uncertain += stats["uncertain_bytes"]
            del bank["entries"][token]
            self.jobs.pop((h, m, token), None)
            i = order["job"]["piece"]
            if hasattr(self, "dispatcher") and hasattr(self.dispatcher, "broker"):
                self.dispatcher.broker.release(h, i, owner_key=token)
                if is_bd:
                    self.dispatcher.broker.release_books(h, order.get("book_files", {}), token)
            log(
                f"{'BD-ROLL' if is_bd else 'ROLL'} {m} {h[:10]} piece={i} {result['status']} served={bool(result.get('served'))} read={stats['read_bytes']} useful={useful_n} attempts={stats.get('attempts', 0)} DAV={stats.get('dav_seconds', 0)}s"
            )
        rolling.reserve(bank)
        if not bank["entries"]:
            del a["hot_orders"][m]
        if not bank["entries"] and all(
            r["status"] in ("failed", "interrupted") for _, _, r in completed
        ):
            state["retry_after"] = now + 30
        a["uncertain_bytes"] = a.get("uncertain_bytes", 0) + pp_uncertain + bd_uncertain
        if pp_uncertain:
            self.state["uncertain_downlink_bytes"] = (
                self.state.get("uncertain_downlink_bytes", 0) + pp_uncertain
            )
        if bd_uncertain:
            self.state["uncertain_baidu_bytes"] = (
                self.state.get("uncertain_baidu_bytes", 0) + bd_uncertain
            )
        # Mutations above and the daily counter are persisted in a single snapshot.
        if pp_paid:
            self.account(a, pp_paid)
        if bd_paid:
            if bd.enabled(a):
                self.account(a, bd_paid)
            else:
                self.account(a, bd_paid, source=bd.SOURCE)
        if not pp_paid and not bd_paid:
            self.save()
        root = delivery.folder(h, m)
        for token, order, result in completed:
            (root / (".meter-" + token)).unlink(missing_ok=True)
            if result.get("accepted"):
                (root / (".verified-" + str(order["job"]["piece"]))).unlink(
                    missing_ok=True
                )

    def collect_hot(self, a, m):
        h = a["btih"]
        key = h, m
        orders = a.setdefault("hot_orders", {})
        if m not in orders:
            return
        order = orders[m]
        if "entries" in order:
            return self.collect_rolling(a, m, order)
        job = self.jobs.get(key)
        if job and not job.done():
            return
        result = None
        if job:
            try:
                result = job.result()
            except Exception as exc:
                log(f"HOT {m} {h[:10]} interrupted {type(exc).__name__}")
        if result is None:
            # Crash reconciliation: preserve the interrupted read window. Never replay an order.
            meter = delivery.meter_for(h, m, order)
            result = dict(
                network=dict(read_bytes=meter.pulled, uncertain_bytes=meter.uncertain),
                served=[],
                accepted=[],
                verified=[],
                baseline={},
                ts=None,
            )
        stats = result["network"]
        delivery.settle(a, m, order, result, time.time())
        uncertain = stats["uncertain_bytes"]
        a["uncertain_bytes"] = a.get("uncertain_bytes", 0) + uncertain
        self.state["uncertain_downlink_bytes"] = (
            self.state.get("uncertain_downlink_bytes", 0) + uncertain
        )
        del orders[m]
        self.jobs.pop(key, None)
        self.account(a, stats["read_bytes"])
        self.save()
        log(
            f"DAV-HOT {m} {h[:10]} verified={result['verified']} served={result['served']} {json.dumps(stats)}"
        )
        root = delivery.folder(h, m)
        for i in result["accepted"]:
            (root / (".verified-" + str(i))).unlink(missing_ok=True)
        (root / (".meter-" + order["batch_id"])).unlink(missing_ok=True)

    def maybe_rotate_sentinel(
        self, cli, a, m, targets, pa, states, pending, piece_size, host_room, seeds, top_prog
    ):
        sentinel = a.get("sentinel_idx")
        if sentinel is None or not targets or m not in a.get("plans", {}):
            return
        h = a["btih"]
        raw_files = cli.files(h)
        fs = {f["index"]: f for f in raw_files}
        sf = fs.get(sentinel)
        if not sf or "piece_range" not in sf:
            return
        s_lo, s_hi = sf["piece_range"]
        if not any(s_lo <= i <= s_hi for i in targets):
            return
        old_selected = {f["index"] for f in a["plans"][m]}
        if {i for i, f in fs.items() if f["priority"]} != old_selected:
            return
        min_floor = max(seeds, min(pa)) if pa else seeds
        allow_release = top_prog >= 0.95 and all(s_lo <= i <= s_hi for i in targets)
        plan_change = b2.rotate_sentinel(
            raw_files,
            pa,
            piece_size,
            a["plans"],
            m,
            sentinel,
            states,
            targets,
            pending,
            min_floor=min_floor,
            allow_release=allow_release,
        )
        if not plan_change:
            return
        new_sentinel, new_plan, new_bytes, delta_bytes = plan_change
        if delta_bytes > host_room:
            return
        new_selected = {f["index"] for f in new_plan}
        try:
            if new_sentinel is not None:
                cli.set_file_prio(h, [new_sentinel], 0)
            cli.set_file_prio(h, [sentinel], 1)
            confirmed = False
            for _ in range(5):
                cur = {f["index"] for f in cli.files(h) if f["priority"]}
                if cur == new_selected:
                    confirmed = True
                    break
                time.sleep(0.1)
            if not confirmed:
                cli.set_file_prio(h, [sentinel], 0)
                if new_sentinel is not None:
                    cli.set_file_prio(h, [new_sentinel], 1)
                log(f"SENTINEL-ROTATE-ROLLBACK {m} {h[:10]} {sentinel}->{new_sentinel}")
                return
        except Exception as exc:
            log(f"SENTINEL-ROTATE-ERR {m} {h[:10]} {type(exc).__name__}")
            return
        a["sentinel_idx"] = new_sentinel
        a["plans"][m] = new_plan
        if "b2_selected" in a:
            a["b2_selected"][m] = new_bytes
        self.save()
        if new_sentinel is None:
            log(f"SENTINEL-RELEASE {m} {h[:10]} file={sentinel} top={top_prog:.3%}")
        else:
            log(f"SENTINEL-ROTATE {m} {h[:10]} {sentinel}->{new_sentinel}")

    def flow_step(self, a, m, peers, t, now):
        h = a["btih"]
        cli = self.client(m)
        state = a.setdefault("flows", {}).setdefault(m, {})
        flagged = {
            ip for ip, rec in a.get("volunteers", {}).items() if rec.get("cheater")
        }
        if not state.get("uptake_v2"):
            state["uptake_v2"] = True
            total_legit_up = sum(
                int(rec.get("uploaded", 0))
                for rec in a.get("volunteers", {}).values()
                if not rec.get("cheater")
            )
            total_pulled = int(a.get("pulled_bytes", 0)) + int(
                a.get("baidu_pulled_bytes", 0)
            )
            if (
                state.get("debt", 0) >= flow.MIN_UNRETURNED
                and not state.get("links")
                and now - state.get("last_offer", 0) > flow.WINDOW
                and total_legit_up >= total_pulled
            ):
                log(
                    f"DEBT-RECONCILE {m} {h[:10]} cleared legacy expired-link debt={state['debt'] / MIB:.1f} MiB (legit_up={total_legit_up / MIB:.1f} MiB >= pulled={total_pulled / MIB:.1f} MiB)"
                )
                state["debt"] = 0
        rolling.uptake(state, peers, now, cheaters=flagged)
        history = a.setdefault("evidence", {}).setdefault(m, [])
        state.update(action="sampling", needed=0, leaders=0, eta_seconds=None)
        if t["state"] not in (
            "downloading",
            "stalledDL",
            "forcedDL",
            "uploading",
            "stalledUP",
            "forcedUP",
        ):
            self.dispatcher.authorize((h, m), (), now)
            history.clear()
            return
        pa = cli.piece_availability(h)
        if len(pa) != t["pieces_num"]:
            self.dispatcher.authorize((h, m), (), now)
            history.clear()
            return
        result = flow.observe_swarm(history, now, peers.values(), t["num_seeds"], pa)
        if not result:
            self.dispatcher.authorize((h, m), (), now)
            a.pop("coverage_sample", None)
            return
        a["coverage_sample"] = dict(time=now, coverage=result["coverage"])
        leaders, velocity, seconds = flow.ceiling(a["buyers"], result["live"], len(pa))
        lead_eat = max(
            (a.get("buyers", {}).get(ip, {}).get("eat_bps", 0) for ip in leaders),
            default=0,
        )
        state["absorb_bps"] = max(
            state.get("consume_bps", 0) / max(1, len(leaders)), lead_eat
        )
        states = cli.get_json("/api/v2/torrents/pieceStates?hash=" + h)
        if len(states) != len(pa):
            self.dispatcher.authorize((h, m), (), now)
            history.clear()
            return
        root = delivery.folder(h, m)
        # Keep downloaded, unserved ranges for re-delivery. Release stale
        # copies if qB already obtained the data. Never credit that race.
        cached_on_disk = set()
        for path in root.glob(".verified-*"):
            suffix = path.name[len(".verified-") :]
            if not suffix.isdecimal() or not 0 <= int(suffix) < len(states):
                continue
            i = int(suffix)
            if states[i] == 2 and not a.get("hot_orders"):
                path.unlink(missing_ok=True)
            else:
                cached_on_disk.add(i)
        partial_since = state.setdefault("partial_since", {})
        for k in list(partial_since):
            idx = int(k) if k.isdecimal() else -1
            if not 0 <= idx < len(states) or states[idx] != 1:
                del partial_since[k]
        raw_ordered = result.get("ordered") or sorted(result["common"])
        stalled_partial = set()
        for i in raw_ordered:
            if states[i] == 1:
                first = partial_since.setdefault(str(i), now)
                if (
                    pa[i] == 0
                    or i in cached_on_disk
                    or now - first >= flow.PARTIAL_STALL_SECONDS
                ):
                    stalled_partial.add(i)
        targets = [i for i in raw_ordered if states[i] == 0] + [
            i for i in raw_ordered if i in stalled_partial
        ]
        if not bd.enabled(a) and len(a.get("machines", ())) > 1 and m in a["machines"]:
            targets = [
                i for i in targets if i % len(a["machines"]) == a["machines"].index(m)
            ]
        cached = [i for i in targets if i in cached_on_disk]
        state["cooling"] = {
            k: end for k, end in state.get("cooling", {}).items() if end > now
        }
        targets = [i for i in targets if str(i) not in state["cooling"] or i in cached]
        n_targets = len(targets)
        piece_size = cli.piece_size(h)
        total_debt = sum(v.get("debt", 0) for v in a["flows"].values())
        debt_cap = flow.torrent_debt_limit(a["flows"].values())
        count, action = flow.decision(
            state, leaders, seconds, now, piece_size, debt=total_debt, limit=debt_cap
        )
        banks = a["hot_orders"]
        pending = {
            o["job"]["piece"]
            for b in banks.values()
            for o in b.get("entries", {}).values()
        }
        reserved = sum(b["limit"] for b in banks.values())
        state["cache_retries"] = {
            k: v for k, v in state.get("cache_retries", {}).items() if now < v
        }
        cached_ready = [
            i for i in cached if i not in pending and str(i) not in state["cache_retries"]
        ]
        cache_only = bool(
            leaders and cached_ready and (seconds is None or seconds > flow.HORIZON)
        )
        if not targets:
            count, action = 0, "no persistent gap"
        if cache_only:
            targets = cached_ready
            count, action = (min(len(cached_ready), flow.MAX_REQUESTS), "retry cached")
        if getattr(self, "state", {}).get("dav_hold", False):
            self.dispatcher.authorize((h, m), (), now)
            count, action = 0, "manual hold: no new DAV"
        if (
            a.get("ending")
            or a.get("review_candidate") == "毕业"
            or a.get("online", 0) >= 2
            or a.get("graduated_count", 0) >= 2
        ):
            count, action = 0, "ending or graduation hold"
        top_prog = max(result["live"].values())
        if count:
            # Renew current targets and push a deep rarest-first batch into the producer queue.
            near_finish_busy = top_prog < 0.70 and any(
                other is not a
                and other.get("hot_orders")
                and max(
                    (b.get("progress", 0) for b in other.get("buyers", {}).values()),
                    default=0,
                )
                >= 0.90
                for other in getattr(self, "active", {}).values()
            )
            if near_finish_busy:
                count = min(count, 16)
            elif not cache_only:
                count = max(count, flow.MAX_REQUESTS + flow.PREFETCH)
            allowed = [i for i in targets if i in pending]
            self.dispatcher.authorize((h, m), allowed, now)
            targets = [i for i in targets if i not in pending]
            count = max(0, count - len(pending))
            if not count:
                action = "in flight"
        else:
            self.dispatcher.authorize((h, m), (), now)
        state.update(
            velocity=velocity,
            eta_seconds=seconds,
            leaders=len(leaders),
            needed=n_targets,
            leader=max(result["live"].values()),
            action=action,
        )
        a.update(common_missing=result["missing"], common_needed=n_targets)
        if state.get("logged") != action or now - state.get("log_ts", 0) >= 60:
            state.update(logged=action, log_ts=now)
            eta = (
                "unknown"
                if velocity is None
                else ("stalled" if seconds is None else str(round(seconds)) + "s")
            )
            log(
                f"FLOW {m} {h[:10]} leaders={len(leaders)} top={state['leader']:.3%} eta={eta} need={n_targets} uptake={state.get('eta', 0):.2f} {action}"
            )
        if getattr(self, "state", {}).get("dav_hold", False):
            self.dispatcher.authorize((h, m), (), now)
            return
        if (
            not count
            or a.get("ending")
            or a.get("review_candidate") == "毕业"
            or a.get("online", 0) >= 2
            or a.get("graduated_count", 0) >= 2
        ):
            return
        check_folder(a)
        if a.get("verified_folder") != a["remote_dir"]:
            raise RuntimeError("unverified DAV folder")
        # Uniform hard ceilings only. Natural BT traffic never counts against the downlink.
        cap = 60 * GIB
        quota = min(
            cap if bd.enabled(a) else self.downlink_room(),
            cap - a.get("pulled_bytes", 0) - a.get('baidu_pulled_bytes', 0) - a.get("uncertain_bytes", 0) - reserved,
            debt_cap - total_debt - reserved,
        )
        if cache_only:
            quota = count * piece_size
        if quota <= 0:
            state["action"] = "budget"
            return
        room = self.capacity("local")[1]
        host_room = room if m == "local" else self.capacity(m)[1]
        if m == "remote" and host_room <= 0:
            return
        if bd.enabled(a) and (self.capacity(m)[0] < 0 or self.capacity('local')[0] < 0):
            return
        self.maybe_rotate_sentinel(
            cli, a, m, targets, pa, states, pending, piece_size, host_room, t["num_seeds"], top_prog
        )
        if not bd.enabled(a) and not cache_only:
            try:
                if bd.attach_books(a, cli.files(h), now):
                    log(
                        f"BD-DUAL {m} {h[:10]} attached {len(a['books'])} read-only books for parallel rescue"
                    )
            except Exception:
                pass
        plan_targets = targets
        if (bd.has_baidu(a) and not bd.enabled(a) and not cache_only
                and top_prog < 0.95 and a.get("book_indexes")):
            plan_targets = broker.prefer_ready(targets, states, pa, cli.files(h), a.get("book_indexes", ()))
        jobs = delivery.plan(cli, a, m, plan_targets, count, room, quota)
        for j in jobs:
            if j["piece"] in stalled_partial:
                j["allow_partial"] = True
        bd_jobs = []
        pp_jobs = list(jobs)
        piece_broker = getattr(self.dispatcher, "broker", None)

        def lease(job, source):
            if not isinstance(piece_broker, broker.ClaimStore):
                return True
            token = os.urandom(16).hex()
            if not piece_broker.claim(h, job["piece"], source, owner_key=token):
                return False
            job["lease_id"] = token
            return True

        if bd.has_baidu(a) and not cache_only:
            bd_cap = min(
                cap - a.get("pulled_bytes", 0) - a.get("baidu_pulled_bytes", 0) - a.get("uncertain_bytes", 0) - reserved,
                debt_cap - total_debt - reserved,
            )
            bd_jobs, pp_jobs = broker.split_dual_cloud(
                jobs,
                a.get("books", {}),
                exclusive_baidu=bd.enabled(a),
                top_prog=top_prog,
                bd_quota=max(0, bd_cap),
                pp_quota=max(0, quota),
                shared_quota=max(0, bd_cap),
                bd_cache_max=bd.CACHE_MAX,
                task=a,
                states=states,
                pending=pending,
                lease_owner=lease,
                cached_bytes=(self.dispatcher.reader.cached_bytes(h, a.get("book_dirs", {}))
                              if isinstance(getattr(self.dispatcher, "reader", None), bd.Reader) else {}),
            )
        else:
            pp_jobs = [j for j in pp_jobs if cache_only or lease(j, "pikpak")]
        all_jobs = bd_jobs + pp_jobs
        if not all_jobs:
            state.update(
                action="no selected gap or budget",
                logged="no selected gap or budget",
            )
            return
        def release_unsubmitted():
            if isinstance(piece_broker, broker.ClaimStore):
                for j in all_jobs:
                    if "lease_id" in j:
                        piece_broker.release(h, j["piece"], owner_key=j["lease_id"])

        try:
            meta_cache = PIKPAK_DIR / "probe_metadata" / (h + ".torrent")
            raw = (
                meta_cache.read_bytes()
                if meta_cache.is_file()
                else cli.get_bytes("/api/v2/torrents/export?hash=" + h)
            )
            auth = None if cache_only or not pp_jobs else dav_auth()
            port = cli.get_json("/api/v2/app/preferences")["listen_port"]
        except Exception:
            release_unsubmitted()
            raise
        if time.time() - now > max(20, 3 * flow.INTERVAL):
            release_unsubmitted()
            return
        bank = banks.setdefault(m, {})
        bd_orders = rolling.enqueue(bank, bd_jobs, leaders, cache_only) if bd_jobs else []
        for order in bd_orders:
            order["cloud_source"] = bd.SOURCE
        pp_orders = rolling.enqueue(bank, pp_jobs, leaders, cache_only) if pp_jobs else []
        self.save()
        self.dispatcher.authorize((h, m), allowed + [j["piece"] for j in all_jobs], now)
        log(
            f"{'CACHE' if cache_only else 'QUEUE'}-HOT {m} {h[:10]} pieces={[j['piece'] for j in all_jobs]}"
            + (f" bd={[j['piece'] for j in bd_jobs]}" if bd_jobs else "")
            + f" reserved={bank['limit'] / MIB:.2f} MiB debt={total_debt / MIB:.2f}/{debt_cap / MIB:.0f} MiB"
        )
        prio = 0 if top_prog >= 0.90 else 1
        for order in bd_orders:
            self.jobs[h, m, order["batch_id"]] = self.dispatcher.submit(
                cli,
                h,
                order,
                None,
                order["job"].get("source_dir", a.get("bd_remote_dir") or a["remote_dir"]),
                raw,
                port,
            )
        for order in pp_orders:
            self.jobs[h, m, order["batch_id"]] = self.dispatcher.submit(
                cli, h, order, auth, a["remote_dir"], raw, port, priority=prio
            )

    def step_active(self, a):
        h = a["btih"]
        if bd.enabled(a):
            bd.validate(a)
            if h in self.protected or a['download_mode'] not in (b2.MODE, flow.MODE):
                raise RuntimeError('refusing protected or legacy BD task')
        if bd.has_baidu(a) and not bd.enabled(a):
            try:
                bd.validate_dual(a)
            except (OSError, PermissionError, ValueError):
                bd.clear_books(a)
        if "plans" not in a:
            self.migrate(a)
        if a.get("preparing"):
            self.prepare(a)
        if not a.get("metadata_file") and not a.get("ending"):
            history.archive(
                PIKPAK_DIR, self.client(a["machines"][0]), a, self.capacity("local")[1]
            )
        if not a.get("ending") and a["download_mode"] == MODE_B:
            self.enable_b2(a)
        if a["download_mode"] == b2.MODE and not a.get("ending"):
            if not a.get("bt_first_ts"):
                self.enable_bt_first(a)
            if not any(b.get("phase") for b in a.get("batches", {}).values()):
                a.update(
                    download_mode=flow.MODE,
                    evidence={},
                    buyers={},
                    flows={},
                    hot_orders={},
                )
                for field in (
                    "rescue_priority",
                    "seeded_assist",
                    "stalled_leaders",
                    "fallback_until",
                ):
                    a.pop(field, None)
                log(f"HOT {h[:10]} activated; existing BT untouched")
        for m in a["machines"]:
            self.collect_hot(a, m)
        if not a.get("ending"):
            prev = a.get("online", 0)
            if time.time() - a.get("flow_sample", 0) < flow.INTERVAL:
                return
            samples = self.samples(a)
            torrents = {m: self.owned(self.client(m), h) for m in samples}
            for m, t_info in torrents.items():
                if t_info.get("state") in ("queuedDL", "queuedUP"):
                    self.client(m).force_start(h)
            now = time.time()
            a["flow_sample"] = now
            if bd.enabled(a) and now - a.get('bd_observed', 0) > flow.MAX_GAP:
                for rec in a.get('volunteers', {}).values():
                    rec.pop('online_since', None)
            policy.observe(a, samples, now)
            if bd.enabled(a):
                a['bd_observed'] = now
                # Do not substitute disconnected, near-complete peers for live graduates.
                a['graduated_ready'] = a['stable']
                a['graduated_count'] = a['online']
            if not a.get("supply_u_only"):
                for b in a.get("buyers", {}).values():
                    b.pop("slow_since", None)
                    b.get("points", []).clear()
                a["supply_u_only"] = True
            if not a.get("auto_loop_v4"):
                a["last_progress_ts"] = now
                a["auto_loop_v4"] = True
            flow.buyers(a, samples, torrents, now)
            record_high_peers(a, samples)
            samples = self.filter_flagged_peers(a, samples, now)
            if bd.enabled(a):
                flagged = {ip for ip, rec in a.get('volunteers', {}).items() if rec.get('cheater')}
                samples = {m: {k: p for k, p in peers.items() if policy.peer_ip(p) not in flagged}
                           for m, peers in samples.items()}
            decision = flow.verdict(a, now)
            if not decision:
                decision = self.ai_pause_step(a, samples, torrents, now)
            if decision:
                for m in a["machines"]:
                    self.dispatcher.authorize((h, m), (), now)
                if getattr(self, "state", {}).get("retention_hold", False):
                    a["review_candidate"] = decision
                    if a.get("hold_logged") != decision:
                        log(
                            f"HOLD {h[:10]} graduation evidence ready; awaiting manual review, no cleanup"
                        )
                        a["hold_logged"] = decision
                else:
                    a["ending"] = decision
                self.save()
            elif a["download_mode"] == flow.MODE:
                for m, peers in samples.items():
                    try:
                        self.flow_step(a, m, peers, torrents[m], now)
                    except Exception as exc:
                        log(f"FLOW {m} {h[:10]} unavailable: {type(exc).__name__}")
            if a["online"] != prev or time.time() - a.get("last_ledger_ts", 0) >= 60:
                self.ledger(a, "进行中")
        if a["download_mode"] != flow.MODE:
            self.transfer(a)
        if getattr(self, "state", {}).get("retention_hold", False):
            if a.get("ending"):
                a["review_candidate"] = a.pop("ending")
                self.save()
            return
        if (
            a.get("ending")
            and not a.get("hot_orders")
            and not any((h, m) in self.jobs for m in a["machines"])
        ):
            self.finish(a)

    def migrate(self, a):
        # Only re-plan a previously admitted relay, never an unrelated BT job.
        h = a["btih"]
        m = a["machines"][0]
        cli = self.client(m)
        t = self.owned(cli, h)
        files = cli.files(h)
        if not register(a, files):
            raise RuntimeError("legacy registration incomplete; manual review required")
        samples = self.samples(a)
        s = policy.snapshot(
            [p for peers in samples.values() for p in peers.values()], t["num_seeds"]
        )
        budgets = {}
        for machine in a["machines"]:
            n, b = self.capacity(machine)
            if n < 0:
                raise RuntimeError("no slot for legacy rescue")
            budgets[machine] = b
        sentinel, plans = policy.make_plan(
            files,
            cli.piece_availability(h),
            s["fast"],
            budgets,
            piece_size=cli.piece_size(h),
        )
        if sentinel is None or not any(plans.values()):
            raise RuntimeError("legacy relay missing sentinel or budget")
        a.update(
            sentinel_idx=sentinel,
            plans=plans,
            window=15,
            fast=s["fast"],
            download_mode=MODE_B,
            start_seed_count=len(a.get("initial_seed_ips", [])),
            preparing=True,
        )
        policy.initialize(a, samples, time.time())
        self.save()
        log(f"MIGRATE {h[:10]} A → B, re-evaluate for 10 minutes")

    def prepare(self, a):
        h = a["btih"]
        if "local" in a["machines"]:
            self.guard_local()
        if "remote" in a["machines"] and h not in self.client("remote").torrents():
            self.owned(self.local, h)
            raw = self.local.get_bytes(f"/api/v2/torrents/export?hash={h}")
            self.remote.add_torrent_bytes(raw, h + ".torrent")
            for _ in range(30):
                if h in self.remote.torrents() and self.remote.files(h):
                    break
                time.sleep(0.2)
        if a["download_mode"] == MODE_A and "ws_last" not in a:
            a.update(
                ws_last=webseed_health()["per_torrent_bytes"].get(h, 0),
                ws_since=time.time(),
            )
        for m, items in a["plans"].items():
            cli = self.client(m)
            self.owned(cli, h)
            fs = {f["index"]: f for f in cli.files(h)}
            wanted = {f["index"] for f in items}
            if (
                (
                    a["sentinel_idx"] is not None
                    and (a["sentinel_idx"] in wanted or a["sentinel_idx"] not in fs)
                )
                or any(
                    fs[f["index"]]["name"] != f["name"]
                    or fs[f["index"]]["size"] != f["size"]
                    for f in items
                )
            ):
                raise RuntimeError("plan does not match metadata")
            if (
                a.get("bt_first_ts")
                and {i for i, f in fs.items() if f["priority"]} != wanted
            ):
                # Avoid changing hundreds of file/partfile mappings under an active writer.
                if not self.owned(cli, h)["state"].startswith("stopped"):
                    cli.force_start(h, False)
                    cli.action(h, "stop")
                    for _ in range(40):
                        if self.owned(cli, h)["state"].startswith("stopped"):
                            break
                        time.sleep(0.25)
                    else:
                        raise RuntimeError("BT selection: stop not confirmed")
            cli.set_file_prio(
                h, [i for i, f in fs.items() if i not in wanted and f["priority"]], 0
            )
            if a["download_mode"] == MODE_A:
                token = TOKEN_PATH.read_text().strip()
                cli.add_webseeds(
                    h,
                    [f"http://{cli.ws_host}/ws/{token}/{i}/{h}/" for i in range(1, 4)],
                )
            else:
                ours = [
                    u
                    for u in cli.webseeds(h)
                    if u.startswith(f"http://{cli.ws_host}/ws/")
                    and u.endswith("/" + h + "/")
                ]
                if ours:
                    cli.post_form(
                        "/api/v2/torrents/removeWebSeeds",
                        {"hash": h, "urls": "|".join(ours)},
                    )
            if a.get("bt_first_ts"):
                cli.set_file_prio(h, [i for i in wanted if not fs[i]["priority"]], 1)
            else:
                cli.set_file_prio(
                    h,
                    [
                        f["index"]
                        for f in items
                        if f["min_avail"]
                        and not f.get("focus_hits")
                        and fs[f["index"]]["priority"] != 6
                    ],
                    6,
                )
                cli.set_file_prio(
                    h,
                    [
                        f["index"]
                        for f in items
                        if (not f["min_avail"] or f.get("focus_hits"))
                        and fs[f["index"]]["priority"] != 7
                    ],
                    7,
                )
            if {f["index"] for f in cli.files(h) if f["priority"]} != wanted:
                raise RuntimeError("waiting for file priorities")
            expected_bytes = sum(int(fs[i]["size"]) for i in wanted if i in fs)
            live_size = int(cli.torrents().get(h, {}).get("size", 0) or 0)
            if expected_bytes > 16 * MIB and live_size < expected_bytes * 0.98:
                log(
                    f"PRIO-REPAIR {m} {h[:10]} libtorrent total_wanted={live_size / GIB:.2f} GiB < expected={expected_bytes / GIB:.2f} GiB; toggling 6->1"
                )
                w_list = sorted(wanted)
                cli.set_file_prio(h, w_list, 6)
                time.sleep(0.3)
                cli.set_file_prio(h, w_list, 1)
            cli.post_form("/api/v2/torrents/setDownloadLimit", {"hashes": h, "limit": "0"})
            cli.force_start(h)
        if "local" not in a["machines"] and h in self.local.torrents():
            t_loc = self.owned(self.local, h)
            root_loc = t_loc["content_path"]
            clean_probe = (
                bool(a.get("probe_root"))
                and a.get("probe_root") == Path(root_loc).name
                and Path(root_loc).parent
                in (Path(LOCAL_DATA_DIR), Path(LOCAL_DATA_DIR) / ".incomplete")
                and not any(
                    k != h and x.get("content_path") == root_loc
                    for k, x in self.local.torrents().items()
                )
            )
            self.local.delete(h, clean_probe)
        a.update(preparing=False, verified_folder=a["remote_dir"])
        self.save()
        self.ledger(a, "进行中")
        log(f"READY {h[:10]} {a['download_mode']} on {a['machines']}")

    def transfer(self, a):
        h = a["btih"]
        if a["download_mode"] == MODE_A:
            try:
                n = webseed_health()["per_torrent_bytes"].get(h, 0)
                delta = n - a["ws_last"] if n >= a["ws_last"] else n
                a["ws_last"] = n
                self.account(a, delta)
            except (OSError, KeyError):
                pass
            if time.time() - a["ws_since"] >= 120 and not a.get("pulled_bytes"):
                a.update(download_mode=MODE_B, preparing=True)
                self.save()
                log(f"{h[:10]} 120s no per-torrent bytes: A → B")
                self.prepare(a)
            else:
                return
        for m, items in a["plans"].items():
            self.batch_step(a, m, items)

    def schedule(self, a, m, state):
        h = a["btih"]
        now = time.time()
        scan = self.scans.get((h, m), {})
        if (
            a["download_mode"] != b2.MODE
            or a.get("online", 0) >= 2
            or not b2.supply(scan)
            or not scan.get("targets")
            or now - scan["ts"] > b2.SCAN
            or now < state.get("retry", 0)
            or scan["ts"] <= state.get("planned_at", 0)
        ):
            return False
        state["planned_at"] = scan["ts"]
        cli = self.client(m)
        left = min(b2.allowance(a, m), self.downlink_room())
        if not a["fast"] and not a.get("trial_passed"):
            # An ordinary trial gets a small sample first. If already able to
            # serve a real domestic peer, let it run before spending more.
            if a.get("trial_ready"):
                return False
            left = min(left, max(scan["piece_size"], 20 * MIB))
        if not left:
            return False
        fs = cli.files(h)
        rows = a["plans"][m]
        selected = {f["index"] for f in rows}
        if {f["index"] for f in fs if f["priority"]} != selected:
            raise RuntimeError("unexpected change in selected files")
        if scan.get("assist") and now < a.get("fallback_until", {}).get(m, 0):
            return False  # Never expand seeded assistance into whole files.
        fallback = now < a.get("fallback_until", {}).get(m, 0)
        ti = None
        if not fallback:
            try:
                ti = b2.metadata(cli, h)
            except (ImportError, NotImplementedError):
                if scan.get("assist"):
                    return False
                fallback = True
        room = self.capacity(m)[1]
        order = b2.plan(ti, fs, scan, selected, a["sentinel_idx"], left, room, fallback)
        if not order["items"]:
            return False
        # Persist the selected-piece upper bound and DAV reservation before
        # changing priorities. An interrupted preparation can therefore resume.
        rows.extend(f for f in order["items"] if f["index"] not in selected)
        a["b2_selected"][m] = b2.selection_bytes(rows, scan["piece_size"])
        payload = order["payload"]
        # Retries consume the same byte envelope as first attempts.
        state.update(
            order,
            phase="selecting",
            batch_id=os.urandom(16).hex(),
            limit=payload,
            priority=scan["priority"],
            assist=scan.get("assist", False),
            progress=scan["progress"],
        )
        if scan.get("assist"):
            log(
                f"SUPPLY {m} {h[:10]} stalled={a.get('stalled_leaders')} common={len(scan['targets'])} batch={payload / MIB:.2f} MiB, BT continues"
            )
        if order["pending_ranges"]:
            state["remaining"] = state.pop("pending_ranges")
            b2.wave(state, scan)
        if fallback:
            a["fallback_batches"] = a.get("fallback_batches", 0) + 1
        self.save()
        return True

    def launch(self, a, m, state):
        h = a["btih"]
        cli = self.client(m)
        check_folder(a)
        t = self.owned(cli, h)
        if t["state"].startswith(("moving", "checking")):
            return
        if m == "local":
            self.guard_local()
        if state["phase"] == "selecting":
            idx = [f["index"] for f in state["items"]]
            if a["sentinel_idx"] in idx:
                raise RuntimeError("sentinel in B2 selection")
            # Do not steer qB onto the very same pieces the DAV worker is fetching.
            current = {f["index"] for f in cli.files(h) if f["priority"]}
            cli.set_file_prio(h, [i for i in idx if i not in current], 1)
            live = {f["index"] for f in cli.files(h) if f["priority"]}
            if live != {f["index"] for f in a["plans"][m]}:
                raise RuntimeError("unconfirmed B2 priorities")
            if m == "local":
                self.guard_local()
            state["phase"] = "pulling"
        jobs = state.get("pending_ranges", [])
        kwargs = dict(auth=dav_auth(), folder=a["remote_dir"])
        if state.get("batch_id"):
            kwargs.update(batch_id=state["batch_id"], limit=state["limit"])
        if jobs:
            kwargs["ranges"] = jobs
        a["trial_ready"] = False
        self.save()
        self.jobs[h, m] = self.pool.submit(
            batch.run, m, "ranges" if jobs else "pull", h, state["items"], **kwargs
        )
        kind = f"B2 {len(jobs)} pieces" if jobs else "B whole files"
        size = sum(j["length"] for j in jobs) if jobs else planned(state["items"])
        log(f"PULL {m} {h[:10]} {kind} {size / MIB:.2f} MiB")

    def batch_step(self, a, m, items):
        h = a["btih"]
        key = (h, m)
        cli = self.client(m)
        state = a.setdefault("batches", {}).setdefault(m, {})
        done = a.setdefault("done", {}).setdefault(m, [])
        if key in self.jobs:
            job = self.jobs[key]
            if not job.done():
                return
            del self.jobs[key]
            state["retry"] = time.time() + 30
            result = job.result()
            if result.get("network"):
                stats = result["network"]
                a.setdefault("last_network", {})[m] = stats
                uncertain = max(
                    0,
                    stats.get("uncertain_bytes", 0)
                    - state.get("accounted_uncertain", 0),
                )
                if uncertain:
                    state["accounted_uncertain"] = stats["uncertain_bytes"]
                    a["uncertain_bytes"] = a.get("uncertain_bytes", 0) + uncertain
                    self.state["uncertain_downlink_bytes"] = (
                        self.state.get("uncertain_downlink_bytes", 0) + uncertain
                    )
                log(f"DAV {m} {h[:10]} {json.dumps(stats, ensure_ascii=False)}")
            delta = max(0, result["pulled"] - state.get("credited", 0))
            state["credited"] = state.get("credited", 0) + delta
            if "verified" in result:
                state.pop("pending_ranges", None)
                state.setdefault("ranges", []).extend(result["verified"])
                if (
                    state.get("remaining")
                    and result["verified"]
                    and not a.get("ending")
                ):
                    state.update(phase="between", retry=0)
                    self.account(a, delta)
                    self.save()
                    return
                ids = b2.indexes(state["ranges"])
                state["items"] = [f for f in state["items"] if f["index"] in ids]
                if not state["ranges"]:
                    # No verified data to merge. Re-evaluate the swarm before
                    # issuing a bounded B fallback, never on a stale file plan.
                    assist = state.get("assist", False)
                    if not assist:
                        a.setdefault("fallback_until", {})[m] = time.time() + 300
                    state.clear()
                    state["retry"] = time.time() + 30
                    self.account(a, delta)
                    self.save()
                    retry = (
                        "retry targeted ranges on fresh evidence"
                        if assist
                        else "B fallback pending"
                    )
                    log(f"B2 {m} {h[:10]} no verified ranges; {retry}")
                    return
                log(
                    f"B2 {m} {h[:10]} verified={len(state['ranges'])} deferred={result['failed']}"
                )
            elif result["errors"]:
                if not result.get("ready"):
                    self.account(a, delta)
                    if state.get("batch_id"):
                        state.clear()
                        state["retry"] = time.time() + 60
                        self.save()
                    raise RuntimeError(f"{m} batch incomplete: {result['errors'][:2]}")
                ready = set(result["ready"])
                state["items"] = [
                    item for item in state["items"] if item["index"] in ready
                ]
                log(
                    f"PARTIAL {m} {h[:10]} ready={len(ready)} deferred={len(result['errors'])}"
                )
            state.update(phase="staged", staged_ts=time.time())
            self.account(a, delta)
            self.save()
        if a.get("ending"):
            return
        if state.get("phase") == "checking":
            t = self.owned(cli, h)
            if t["state"].startswith("checking") or time.time() - state["check_ts"] < 2:
                return
            if t["state"] in ("error", "missingFiles"):
                raise RuntimeError("qBittorrent recheck failed")
            cli.action(h, "start")
            if state.get("ranges"):
                states = cli.get_json("/api/v2/torrents/pieceStates?hash=" + h)
                good, bad = b2.confirm(a, state, states)
                log(f"B2 VERIFY {m} {h[:10]} accepted={good} missed={bad}")
                batch.run(m, "discard", h, state["items"], ranges=state["ranges"])
            else:
                done.extend(
                    f["index"] for f in state["items"] if f["index"] not in done
                )
            log(f"RECHECK {m} {h[:10]} start; completed={t['completed'] / MIB:.1f} MiB")
            state.clear()
            state["retry"] = time.time() + (15 if a["fast"] else 90)
            self.scans.pop(key, None)
            a.get("evidence", {}).pop(m, None)
            a.pop("coverage_sample", None)
            self.save()
            self.ledger(a, "进行中")
            self.reconnect(cli, a)
            return
        if state.get("phase") == "between":
            scan = self.scans.get(key, {})
            if scan.get("ts", 0) <= state.get("planned_at", 0):
                return
            if (
                not a.get("online", 0) >= 2
                and time.time() - scan["ts"] <= b2.SCAN
                and b2.wave(state, scan)
            ):
                state["phase"] = "pulling"
                self.save()
                self.launch(a, m, state)
                return
            ids = b2.indexes(state["ranges"])
            state["items"] = [f for f in state["items"] if f["index"] in ids]
            state.update(phase="staged", staged_ts=time.time())
            self.save()
        if state.get("phase") == "staged":
            t = self.owned(cli, h)
            if t["state"].startswith(("moving", "checking")):
                return
            if a.get("online", 0) >= 2:
                return
            # Avoid cutting an effective upload, particularly during a graduation hold.
            age = time.time() - state.setdefault("staged_ts", time.time())
            delay = 90 if state.get("progress", 0) >= 0.99 else 300
            if state.get("assist"):
                delay = 90 if t.get("upspeed", 0) >= 300 * 1024 else 15
            if t.get("upspeed", 0) > 0 and age < delay:
                return
            if state.get("ranges"):
                states = cli.get_json("/api/v2/torrents/pieceStates?hash=" + h)
                if all(states[j["piece"]] == 2 for j in state["ranges"]):
                    batch.run(m, "discard", h, state["items"], ranges=state["ranges"])
                    state.clear()
                    self.scans.pop(key, None)
                    self.save()
                    return
            if m == "local":
                self.guard_local()
            cli.action(h, "stop")
            try:
                for _ in range(40):
                    if self.owned(cli, h)["state"].startswith("stopped"):
                        break
                    time.sleep(0.25)
                else:
                    raise RuntimeError("stop not confirmed")
                live = {f["index"]: f for f in cli.files(h)}
                skip = []
                for f in state["items"]:
                    current = live[f["index"]]
                    if (
                        f["index"] == a["sentinel_idx"]
                        or not current["priority"]
                        or current["name"] != f["name"]
                        or current["size"] != f["size"]
                    ):
                        raise RuntimeError("changed file selection")
                    if current["progress"] >= 1:
                        skip.append(f["index"])
                # priority=0 may have moved a previously incomplete torrent to
                # save_path. Re-read the actual root *after* stop, not the preference.
                root = self.owned(cli, h)["content_path"]
                ranges = state.get("ranges", [])
                if ranges:
                    states = cli.get_json("/api/v2/torrents/pieceStates?hash=" + h)
                    result = batch.run(
                        m,
                        "patch",
                        h,
                        state["items"],
                        ranges=ranges,
                        states=states,
                        content_root=root,
                    )
                    state["patched_ids"] = result["patched_ids"]
                    log(f"B2 PATCH {m} {h[:10]} written={len(state['patched_ids'])}")
                else:
                    result = batch.run(
                        m, "link", h, state["items"], skip=skip, content_root=root
                    )
                    log(
                        f"LINK {m} {h[:10]} {result['linked']} hardlinks; BT finished {len(skip)}"
                    )
                cli.action(h, "recheck")
                a["trial_ready"] = False
                state.update(phase="checking", check_ts=time.time())
                self.save()
            except Exception:
                cli.action(h, "start")
                raise
            return
        if state.get("phase") in ("selecting", "pulling"):
            if time.time() >= state.get("retry", 0):
                self.launch(a, m, state)
        elif self.schedule(a, m, state):
            self.launch(a, m, state)

    def _sync_supply(self, tasks, excluded, room, refresh=None):
        cfg = bd.settings()
        if not cfg.get("auto_sync"):
            return self.supply.ensure_dirs(excluded), 0
        if refresh and refresh not in excluded and bd.permitted(refresh, {}, cfg):
            bd.refresh_openlist_dir(bd.root_dir(cfg), cfg)
            bd.refresh_openlist_dir(bd.remote_dir_for(refresh, cfg), cfg)
        created, found = self.supply.sync(tasks, excluded=excluded)
        if room > 0 and cfg.get("auto_capture"):
            reader = bd.Reader()
            changed = False
            for h in cfg.get("torrent_files", {}):
                if h in excluded or h in self.supply.index["books"]:
                    continue
                try:
                    result = capture.bootstrap(h, room, reader)
                    changed |= result == "verified"
                    log(f"BD-IMPORT {h[:10]} {result}")
                except Exception as exc:
                    log(f"BD-IMPORT {h[:10]} unavailable: {type(exc).__name__}")
                    if getattr(exc, "code", 0) in (401, 403, 429):
                        break
            if changed:
                _, found = self.supply.sync(tasks, excluded=excluded)
        return created, found

    def supply_step(self, now):
        # All slow listings happen off the scheduler thread. Only this thread touches a.
        try:
            cfg = bd.settings()
            if self.supply_future is not None:
                if not self.supply_future.done():
                    return
                future, self.supply_future = self.supply_future, None
                created, found = future.result()
                if cfg.get("auto_sync"):
                    for h, files in self.supply_tasks.items():
                        if h in self.active and h not in self.protected:
                            self.supply.apply(self.active[h], files)
                log(f"BD-SUPPLY created_dirs={created} found_books={found}")
            refresh = None
            if cfg.get("auto_sync") and now >= getattr(self, "refresh_after", 0):
                refresh = self.supply.consume_refresh()
                if refresh:
                    self.supply_after = 0
            if now < self.supply_after or not (cfg.get("auto_sync") or cfg.get("auto_mkdir")):
                return
            self.refresh_after = now + 15
            self.supply_after = now + cfg.get("auto_sync_seconds", 120)
            excluded = set(self.protected)
            tasks = {}
            for h, a in self.active.items():
                if h in excluded or not bd.permitted(h, a, cfg):
                    excluded.add(h)
                elif cfg.get("auto_sync"):
                    try:
                        tasks[h] = self.client(a["machines"][0]).files(h)
                    except Exception:
                        continue
            room = 0
            if cfg.get("auto_capture") and now >= self.capture_after:
                self.capture_after = now + 1800
                if self.downlink_room() >= capture.IMPORT_CAP:
                    room = capture.IMPORT_CAP
            self.supply_tasks = tasks
            self.supply_future = self.pool.submit(self._sync_supply, tasks, excluded, room, refresh)
        except Exception as exc:
            self.refresh_after = self.supply_after = now + 900
            log(f"BD-SUPPLY unavailable: {type(exc).__name__}")

    def tick(self):
        def _active_priority(kv):
            _, a = kv
            top_prog = max(
                (b.get("progress", 0) for b in a.get("buyers", {}).values()),
                default=0.0,
            )
            max_debt = max(
                (int(fl.get("debt", 0)) for fl in a.get("flows", {}).values()),
                default=0,
            )
            if top_prog >= 0.95:
                tier = 0  # near graduation: finish fast to free slot
            elif a.get("live_cn", 0) > 0 and max_debt < 128 * MIB:
                tier = 1  # hungry domestic swarm: keep fed
            else:
                tier = 2
            return (tier, -top_prog)

        ordered = sorted(list(self.active.items()), key=_active_priority)
        self.supply_step(time.time())
        for h, a in ordered:
            try:
                self.step_active(a)
            except Exception as exc:
                log(f"ACTIVE {h[:10]} {exc}")
        try:
            self.step_probes()
        except Exception as exc:
            log(f"PROBES {exc}")
        self.save()
        try:
            index = anna_index(catalog_files())
            for h, task in {**self.active, **self.probes}.items():
                src = origin(h, index)
                task.update(
                    torrent_url=src.get("anna_torrent_url"),
                    magnet=src.get("magnet_link"),
                )
            history.render(PIKPAK_DIR, self.ledger_rows(), self.active, self.probes)
        except Exception as exc:
            log(f"HISTORY {type(exc).__name__}")

    def print_status(self):
        print("Daily:", self.daily)
        print(
            f"Cloud2qB 共用下行：已计+预留 {(b2.ACCOUNT_CAP - self.downlink_room()) / 1e9:.3f}/4000 GB（含旧账估计，不代表官方余额）"
        )
        for m in ("local", "remote"):
            if m == "remote" and not self.remote:
                continue
            slots, budget = self.capacity(m)
            print(f"{config.name(m)} slots={slots} budget={budget / GIB:.2f} GiB")
        for h, a in self.active.items():
            print(
                h[:10],
                list(map(config.name, a["machines"])),
                a.get("download_mode", "legacy"),
                {
                    m: (v.get("action"), v.get("needed"), round(v.get("eta", 0), 2))
                    for m, v in a.get("flows", {}).items()
                },
                "before=",
                a.get("missing_before"),
                "reintroduced=",
                len(a.get("reintroduced_ids", [])),
                "external=",
                b2.recovery(a, time.time()),
                "active_buyers=",
                sum(b["kind"] == "active" for b in a.get("buyers", {}).values()),
                f"pulled={a.get('pulled_bytes', 0) / MIB:.2f} MiB",
                "online=",
                a.get("online", 0),
                "stable=",
                a.get("stable", 0),
            )
        for h, p in self.probes.items():
            print(
                f"BT {config.name('local')}" if p.get("bt_wanted") else "PROBE",
                h[:10],
                p["name"],
                "元数据等待"
                if not p.get("meta_ready_ts")
                else (
                    f"BT先下 {p.get('bt_completed', 0) / MIB:.1f}MiB {p.get('bt_speed', 0) / 1024:.0f}KiB/s"
                    if p.get("bt_wanted")
                    else "等待BT名额/可用片"
                ),
                int(time.time() - p.get("meta_ready_ts", p["added_ts"])),
                "s",
                "教育网" if p.get("seen_edu") else "",
                p.get("start_situation", ""),
                "common=" + str(p.get("persistent_gaps", "?")),
            )


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    mode = ap.add_mutually_exclusive_group(required=True)
    for name in ("daemon", "once", "status"):
        mode.add_argument("--" + name, action="store_true")
    ap.add_argument(
        "--prefer-a", action="store_true", help="opt in to WebSeed with 120s fallback"
    )
    args = ap.parse_args()
    os.umask(0o077)
    config.qb_credentials("local")
    PIKPAK_DIR.mkdir(parents=True, exist_ok=True, mode=0o700)
    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    if args.status:
        QuantifiedRelayDaemon().print_status()
        return
    dav_auth()  # fail before starting any probes
    if args.prefer_a or config.DELETE_REMOTE:
        if not TOKEN_PATH.is_file():
            ap.error("WebSeed gateway required; start python3 -m tools.pikpak_webseed_daemon first")
        webseed_health()
    with (PIKPAK_DIR / ".relay.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        daemon = QuantifiedRelayDaemon(args.prefer_a)
        daemon.initial_triage()
        if LEDGER_JSONL.exists():
            daemon.write_ledger(daemon.ledger_rows())
        for a in daemon.active.values():
            if a.get("started_ts") and not a.get("ending"):
                daemon.ledger(a, "进行中")
        log("Relay started; default " + (MODE_A if args.prefer_a else flow.MODE))
        while True:
            daemon.tick()
            if args.once and not daemon.jobs:
                break
            time.sleep(3)


if __name__ == "__main__":
    main()
