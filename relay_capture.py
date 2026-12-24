"""Opt-in, bounded import of real, complete PikPak files into empty BTIH folders."""

import hashlib
import json
import tempfile
import time
from pathlib import Path
from urllib.request import Request

import relay_baidu as bd
import relay_supply as supply

# Never bulk mirror an archive. One verified bootstrap per hash, bounded across restarts.
IMPORT_CAP = 64 * bd.policy.MIB


def ledger_path():
    return bd.ps.PIKPAK_DIR / "baidu_import.json"


def ledger():
    try:
        return json.loads(ledger_path().read_text())
    except FileNotFoundError:
        return dict(reserved=0, records={})


def save(state):
    path = ledger_path()
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    bd.history.atomic(path, json.dumps(state, sort_keys=True).encode())


def candidates(ti, files, auth):
    if not ti.name().isascii() or not ti.name().isdecimal():
        return []
    root = "/My Pack/" + ti.name() + "/"
    ps = bd.ps
    req = Request(
        ps.DEFAULT_WEBDAV_URL.rstrip("/") + ps.encode_dav_path(root) + "/",
        method="PROPFIND",
        headers={"Authorization": auth, "Depth": "1"},
        data=b'<D:propfind xmlns:D="DAV:"><D:prop><D:getcontentlength/></D:prop></D:propfind>',
    )
    with ps.build_webdav_opener(None).open(req, timeout=15) as resp:
        if resp.status != 207:
            raise ValueError("PikPak listing unavailable")
        rows = bd.ET.fromstring(resp.read(16 * bd.policy.MIB))
    available = {}
    for node in rows:
        path = bd.unquote(bd.urlsplit(node.findtext("{DAV:}href", "")).path)
        name = path[len(root) :]
        if not path.startswith(root) or not bd._safe_book_filename(name):
            continue
        for prop in node.findall("{DAV:}propstat"):
            status = prop.findtext("{DAV:}status", "").split()
            size = prop.findtext("{DAV:}prop/{DAV:}getcontentlength", "")
            if len(status) >= 2 and status[1] == "200" and size.isdecimal():
                available[Path(name).stem.lower(), int(size)] = name
    result = []
    fs = ti.files()
    unit = ti.piece_length()
    for f in files:
        try:
            name = bd.book(f)
        except ValueError:
            continue
        filename = available.get((name, f["size"]))
        start = fs.file_offset(f["index"])
        piece = (start + unit - 1) // unit
        offset = piece * unit - start
        if filename and offset + unit <= f["size"]:
            result.append((f["size"], name, filename, piece, offset))
    return sorted(result)


def publish(h, name, data, cfg):
    remote = bd.remote_dir_for(h, cfg)
    if (
        not cfg.get("auto_capture")
        or not cfg.get("root")
        or h not in cfg.get("allowed_hashes", [])
        or h not in cfg.get("torrent_files", {})
        or not bd.permitted(h, {}, cfg)
        or remote != bd.root_dir(cfg) + h
        or not 0 < len(data) <= bd.BOOK_MAX
        or hashlib.md5(data, usedforsecurity=False).hexdigest() != name
    ):
        raise PermissionError("unapproved complete copy")
    _, files = supply.metadata(h, cfg["torrent_files"][h])
    if not any(
        Path(f["name"]).stem.lower() == name and f["size"] == len(data) for f in files
    ):
        raise PermissionError("not in authorized metadata")
    for node in bd.listing(cfg, remote):
        path = bd.unquote(bd.urlsplit(node.findtext("{DAV:}href", "")).path).rstrip("/")
        if Path(path).stem.lower() == name:
            raise FileExistsError("destination occupied")
    if bd.settings() != cfg:
        raise PermissionError("import revoked")
    req = Request(
        bd.DAV + bd.quote(remote) + "/" + name,
        data=data,
        method="PUT",
        headers={
            "Authorization": bd.ps.make_auth_header(cfg["username"], cfg["password"]),
            "Content-Type": "application/octet-stream",
            "If-None-Match": "*",
        },
    )
    with bd.direct().open(req, timeout=90) as resp:
        if resp.status != 201:
            raise OSError("unexpected create response")


def bootstrap(h, room, reader):
    cfg = bd.settings()
    state = ledger()
    if (
        not cfg.get("auto_capture")
        or not bd.permitted(h, {}, cfg)
        or h not in cfg.get("torrent_files", {})
        or h in state["records"]
        or bd.remote_dir_for(h, cfg) != bd.root_dir(cfg) + h
    ):
        return "disabled"
    ti, files = supply.metadata(h, cfg["torrent_files"][h])
    if supply.SupplyManager().discover(h, files):
        return "present"
    ps = bd.ps
    _, user, password = ps.load_webdav_defaults()
    if not user or not password:
        raise PermissionError("missing source credentials")
    auth = ps.make_auth_header(user, password)
    matches = candidates(ti, files, auth)
    if not matches:
        return "no-match"
    size, name, filename, i, offset = matches[0]
    if size > min(room, IMPORT_CAP - state["reserved"]) or cfg != bd.settings():
        return "budget-or-revoked"
    # Persist the entire attempt up front. A crash never causes automatic re-spend.
    state["reserved"] += size
    rec = state["records"][h] = dict(
        name=name, size=size, piece=i, status="reserved", ts=time.time()
    )
    save(state)
    with tempfile.TemporaryDirectory(dir="/dev/shm") as tmp:
        path = Path(tmp) / name
        part = dict(name=ti.name() + "/" + filename, size=size, length=size, offset=0)
        ps.download_dav(
            ps.build_webdav_opener(None),
            ps.DEFAULT_WEBDAV_URL,
            auth,
            "/My Pack/" + ti.name(),
            [part],
            path,
            ps.PullStats(),
            ps.BatchMeter(None, size),
            max_retries=1,
        )
        data = path.read_bytes()
    stop = offset + ti.piece_length()
    if len(data) != size or hashlib.sha1(
        data[offset:stop]
    ).digest() != ti.hash_for_piece(i):
        raise ValueError("source piece mismatch")
    publish(h, name, data, cfg)
    rec.update(status="uploaded", pikpak_bytes=size)
    save(state)
    del data
    bd.refresh_openlist_dir(bd.root_dir(cfg), cfg)
    bd.refresh_openlist_dir(bd.remote_dir_for(h, cfg), cfg)
    part.update(name=name)
    meter = ps.BatchMeter(None, size)
    data = reader.read(h, part, meter, lambda: cfg == bd.settings())
    if hashlib.sha1(data[offset:stop]).digest() != ti.hash_for_piece(i):
        raise ValueError("roundtrip piece mismatch")
    rec.update(status="verified", baidu_bytes=meter.pulled)
    save(state)
    return "verified"
