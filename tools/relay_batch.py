"""Mode B. Same short-lived staging worker locally and over authenticated SSH."""

from __future__ import annotations

import inspect
import json
import shlex
import subprocess
import sys
from pathlib import Path

import cloud2qb_config as config
import pikpak_supplement as ps

SSH = [
    "ssh",
    "-o",
    "BatchMode=yes",
    "-o",
    "StrictHostKeyChecking=yes",
    "-o",
    "ConnectTimeout=6",
]


def ssh_command():
    if not config.REMOTE_ENABLED:
        raise RuntimeError("remote node disabled")
    return SSH + [config.SSH_HOST]


def home_free():
    cmd = ssh_command() + ["df -B1 --output=avail -- " + shlex.quote(str(config.REMOTE_DATA_DIR))]
    return int(subprocess.check_output(cmd, timeout=12, text=True).splitlines()[-1])


def safe_name(name):
    parts = name.split("/")
    return len(parts) == 2 and all(p not in ("", ".", "..") and "\\" not in p and "\0" not in p for p in parts)


def safe(root, rel):
    dst = root / rel
    if not dst.is_relative_to(root) or dst.resolve() != dst or dst.is_symlink():
        raise ValueError("unsafe path")
    return dst


def validate_ranges(job):
    """Validate even cached/completed jobs before doing any I/O on their behalf."""
    import re

    def number(n, minimum=0):
        return type(n) is int and minimum <= n < 2**63

    files = {}
    names = set()
    roots = set()
    for f in job["items"]:
        i, name = f["index"], f["name"]
        if (not number(i) or i in files or not safe_name(name) or name in names
                or not number(f["size"], 1)):
            raise ValueError("invalid file")
        files[i] = f
        names.add(name)
        roots.add(name.split("/")[0])
    if len(roots) > 1 or ("torrent_root" in job and roots - {job["torrent_root"]}):
        raise ValueError("unexpected content root")

    states = job.get("states")
    if job["op"] == "patch" and (not isinstance(states, list) or not job.get("torrent_root")):
        raise ValueError("missing stopped torrent metadata")
    pieces = set()
    spans = {}
    result = []
    for j in job["ranges"]:
        piece = j["piece"]
        if (not number(piece) or piece in pieces or not number(j["length"], 1)
                or not re.fullmatch("[0-9a-fA-F]{40}", j["digest"])):
            raise ValueError("invalid piece")
        pieces.add(piece)
        parts = j.get("parts", [j])
        if not isinstance(parts, list) or not parts:
            raise ValueError("empty piece")
        total = 0
        previous = -1
        for k, p in enumerate(parts):
            i, start, n, size = p["index"], p["offset"], p["length"], p["size"]
            if (not number(i) or i <= previous or not safe_name(p["name"])
                    or not number(size, 1) or not number(start) or not number(n, 1)
                    or start + n > size or (k and start) or (k + 1 < len(parts) and start + n != size)):
                raise ValueError("invalid piece span")
            if job["op"] != "discard":
                f = files.get(i)
                if not f or (f["name"], f["size"]) != (p["name"], size):
                    raise ValueError("part outside selection")
                if "piece_range" in f and not f["piece_range"][0] <= piece <= f["piece_range"][1]:
                    raise ValueError("piece outside file")
            previous = i
            spans.setdefault(i, []).append((start, start + n, piece))
            total += n
        if total != j["length"]:
            raise ValueError("piece length mismatch")
        if job["op"] == "patch":
            if piece >= len(states) or not number(states[piece]) or states[piece] > 2:
                raise ValueError("invalid piece state")
            if states[piece] == 2:
                continue
        result.append((j, parts))
    for intervals in spans.values():
        intervals.sort()
        for a, b in zip(intervals, intervals[1:]):
            if a[1] > b[0] or a[2] >= b[2]:
                raise ValueError("overlapping or reversed pieces")
    return result


def verified(path, job):
    import hashlib

    if path.is_symlink() or not path.is_file() or path.stat().st_size != job["length"]:
        return False
    sha = hashlib.sha1()
    with path.open("rb") as fp:
        for chunk in iter(lambda: fp.read(1024**2), b""):
            sha.update(chunk)
    return sha.hexdigest() == job["digest"].lower()


def copy_extents(src, dst, size, space=None):
    """Preserve BT bytes without materializing holes; fail closed on unsupported filesystems."""
    import contextlib
    import errno
    import os

    if src.is_symlink() or not src.is_file() or src.stat().st_size > size or src.stat().st_nlink != 1:
        raise ValueError("unexpected existing file")
    with src.open("rb") as fp:
        end = os.fstat(fp.fileno()).st_size
        pos = 0
        while pos < end:
            try:
                pos = os.lseek(fp.fileno(), pos, os.SEEK_DATA)
            except OSError as exc:
                if exc.errno == errno.ENXIO:
                    break
                raise
            stop = min(end, os.lseek(fp.fileno(), pos, os.SEEK_HOLE))
            if stop <= pos:
                raise OSError("bad sparse extent")
            while pos < stop:
                count = min(stop - pos, 16 * 1024**2)
                with space(count) if space else contextlib.nullcontext():
                    n = os.copy_file_range(fp.fileno(), dst.fileno(), count, pos, pos)
                if not n:
                    raise OSError("short copy")
                pos += n


def patch_files(stage, base, ranges, space):
    """Caller must have confirmed stop. Validate the actual bytes staged for
    replacement, across *all* files, before publishing even the first inode.
    """
    import hashlib
    import os
    import tempfile
    from pathlib import Path

    def snapshot(dst, size):
        if dst.is_symlink():
            raise ValueError("symlink destination")
        if not dst.exists():
            return None
        st = dst.stat()
        if not dst.is_file() or st.st_nlink != 1 or st.st_size > size:
            raise ValueError("unexpected existing file")
        return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns

    # Scratch reservation is max(file size), not sum(file sizes). Bind each
    # fragment to the validated piece, then recheck the exact bytes we write.
    files = {}
    for j, parts, path in ranges:
        if not path.is_file() or path.stat().st_size != j["length"]:
            raise ValueError("missing verified piece")
        sha = hashlib.sha1()
        with path.open("rb") as fp:
            for p in parts:
                dst = safe(base, p["name"])
                if dst not in files:
                    files[dst] = (p["size"], snapshot(dst, p["size"]), [])
                writes = files[dst][2]
                pos, left = p["offset"], p["length"]
                while left:
                    offset = fp.tell()
                    data = fp.read(min(left, 1024**2))
                    if not data:
                        raise ValueError("truncated verified piece")
                    sha.update(data)
                    writes.append((j["piece"], path, offset, pos, len(data), hashlib.sha1(data).digest()))
                    pos += len(data)
                    left -= len(data)
            if fp.read(1) or sha.hexdigest() != j["digest"].lower():
                raise ValueError("invalid verified piece")

    changed = set()
    with tempfile.TemporaryDirectory(dir=stage, prefix=".patch-") as tmpdir:
        tmp, link = Path(tmpdir) / "copy", Path(tmpdir) / "ready"
        for dst, (size, original, writes) in files.items():
            safe(base, dst.relative_to(base))
            if snapshot(dst, size) != original:
                raise RuntimeError("destination changed during patch")
            dirty = False
            with tmp.open("xb", buffering=0) as out:
                for piece, path, offset, pos, n, digest in writes:
                    with path.open("rb") as fp:
                        data = os.pread(fp.fileno(), n, offset)
                    if len(data) != n or hashlib.sha1(data).digest() != digest:
                        raise ValueError("sidecar changed during patch")
                    if original is not None:
                        with dst.open("rb") as old:
                            if os.pread(old.fileno(), n, pos) == data:
                                continue
                    if not dirty:
                        out.truncate(size)
                        if original is not None:
                            copy_extents(dst, out, size, space)
                        dirty = True
                    with space(n):
                        if os.pwrite(out.fileno(), data, pos) != n:
                            raise OSError("short patch write")
                    changed.add(piece)
                if dirty:
                    os.fsync(out.fileno())
            if not dirty:
                tmp.unlink()
                continue
            dst.parent.mkdir(parents=True, exist_ok=True)
            safe(base, dst.relative_to(base))
            if snapshot(dst, size) != original:
                raise RuntimeError("destination changed during patch")
            os.link(tmp, link)
            tmp.unlink()
            os.replace(link, dst)
    patched = [j["piece"] for j, _, _ in ranges if j["piece"] in changed]
    return {"patched": len(patched), "patched_ids": patched}


def pull_files(job, supplement, stage, ranges, space):
    import re
    from concurrent.futures import ThreadPoolExecutor

    metered = "batch_id" in job or "limit" in job
    path = None
    if metered:
        if (type(job.get("limit")) is not int or job["limit"] < 0
                or not re.fullmatch("[0-9a-fA-F]{1,128}", job.get("batch_id", ""))):
            raise ValueError("invalid batch budget")
        path = safe(stage, ".meter-" + job["batch_id"].lower())
    meter = supplement["BatchMeter"](path, job.get("limit"))
    stats = supplement["PullStats"]()
    pieces = job["op"] == "ranges"
    tasks = ranges if pieces else [(f, None, safe(stage, f["name"])) for f in job["items"]]

    def fetch(task):
        f, parts, dst = task
        try:
            if pieces and verified(dst, f):
                return 0, None
            opener = supplement["build_webdav_opener"](None)
            args = opener, job.get("webdav_url") or supplement["DEFAULT_WEBDAV_URL"], job["auth"], job["folder"]
            if pieces:
                _, n = supplement["download_dav"](*args, parts, dst, stats, meter, digest=f["digest"], space=space)
            else:
                _, n = supplement["download_one_webdav"](
                    *args, f["name"], f["size"], stats=stats, meter=meter, space=space, staging=stage
                )
            return n, None
        except Exception as exc:
            return 0, f"{f['piece' if pieces else 'index']}: {type(exc).__name__}"

    with ThreadPoolExecutor(max_workers=5) as pool:
        results = list(pool.map(fetch, tasks))
    if meter.broken:
        raise RuntimeError("byte meter unavailable")
    good = [f for (f, _, _), (_, error) in zip(tasks, results) if not error]
    network = stats.summary(sum(n for n, _ in results))
    network.update(read_bytes=meter.pulled - meter.initial, uncertain_bytes=meter.uncertain)
    # Unmetered legacy callers credit the full staged set after a restart.
    pulled = meter.pulled if metered else sum(f["length" if pieces else "size"] for f in good)
    if pieces:
        return dict(network=network, pulled=pulled, verified=good, failed=len(tasks) - len(good))
    return dict(network=network, pulled=pulled, errors=[e for _, e in results if e],
                ready=[f["index"] for f in good])


def worker(job, supplement):
    import contextlib
    import fcntl
    import os
    import re
    import shutil
    import threading
    import time
    from pathlib import Path

    h = job["hash"]
    if not re.fullmatch("[0-9a-f]{40}", h):
        raise ValueError("invalid staging ID")
    stage = safe(Path(job["staging"]), h)
    base = Path(job["base"])
    op = job["op"]
    if op == "usage":
        # Do not claim blocks still linked by another torrent.
        total = 0
        for parent in (stage, safe(base, job["torrent_root"])):
            if parent.is_dir():
                for path in parent.rglob("*"):
                    if not path.is_symlink() and path.is_file():
                        st = path.stat()
                        if st.st_nlink == 1:
                            total += st.st_blocks * 512
        return {"bytes": total}
    if op not in ("cleanup", "pull", "link", "ranges", "patch", "discard"):
        raise ValueError("unknown job")
    items = job["items"]
    if op not in ("ranges", "patch", "discard"):
        job["ranges"] = []
    selected = validate_ranges(job)
    for f in items:
        safe(stage, f["name"])
        safe(base, f["name"])
    if op in ("cleanup", "discard") and not stage.exists():
        return {}
    stage.mkdir(parents=True, exist_ok=True, mode=0o700)
    with safe(stage, ".pull.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if not os.path.samestat(os.fstat(lock.fileno()), (stage / ".pull.lock").stat()):
            raise RuntimeError("staging removed")
        if op == "cleanup":
            shutil.rmtree(stage)
            return {}
        ranges = [(j, parts, safe(stage, ".verified-" + str(j["piece"]))) for j, parts in selected]
        if op == "discard":
            for _, _, path in ranges:
                path.unlink(missing_ok=True)
            return {}

        # Serialize just the free-space check + actual allocation on remote, even
        # across torrents. Never hold the shared storage guard over DAV I/O.
        guard = threading.Lock()

        @contextlib.contextmanager
        def space(n):
            if not job["remote"]:
                yield
                return
            with guard:
                fd = os.open(stage.parent, os.O_DIRECTORY)
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX)
                    if shutil.disk_usage(stage).free - n - 1024**2 < 50 * 1024**3:
                        raise RuntimeError("remote storage reserve")
                    yield
                finally:
                    os.close(fd)

        if op in ("pull", "ranges", "patch"):
            # A stopped torrent may live directly under data/ and .incomplete
            # may not have been created yet.
            parent = base
            while not parent.exists():
                parent = parent.parent
            if stage.stat().st_dev != parent.stat().st_dev:
                raise RuntimeError("different filesystems")
            needed = (sum(f["size"] for f in items) if op == "pull"
                      else sum(j["length"] for j, _, _ in ranges))
            with space(needed):
                pass
            if op == "patch":
                return patch_files(stage, base, ranges, space)
            # SSH disconnect need not terminate an earlier pre-lock worker.
            while job["remote"] and op == "pull" and any(
                part.stat().st_mtime > time.time() - 90 for part in stage.glob("*/*.part") if part.exists()
            ):
                time.sleep(3)
            return pull_files(job, supplement, stage, ranges, space)

        linked = 0
        for f in items:
            src = safe(stage, f["name"])
            dst = safe(base, f["name"])
            if f["index"] in job["skip"]:
                src.unlink(missing_ok=True)
                continue
            if not src.is_file() or src.stat().st_size != f["size"]:
                raise RuntimeError("unverified staged data")
            dst.parent.mkdir(parents=True, exist_ok=True)
            if dst.exists() and (not dst.is_file() or dst.stat().st_nlink != 1):
                raise RuntimeError("refusing unexpected destination")
            tmp = stage / (".link-" + str(f["index"]))
            tmp.unlink(missing_ok=True)
            os.link(src, tmp)
            os.replace(tmp, dst)
            src.unlink()
            linked += 1
        return dict(linked=linked)


# No credentials or untrusted filenames in argv, environment, or remote scripts.
RUNNER = """import json,sys
job=json.load(sys.stdin)
mod={"__name__":"supplement"}
exec(job.pop("source"),mod)
exec(job.pop("worker"))
print(json.dumps(worker(job,mod)))"""


def run(machine, op, h, items=(), **kwargs):
    remote = machine == "remote"
    if machine != "local" and not (remote and config.REMOTE_ENABLED):
        raise ValueError("unknown or disabled worker")
    data_dir = config.REMOTE_DATA_DIR if remote else ps.DATA_DIR
    staging = (data_dir.parent if remote else ps.PIKPAK_DIR) / "_staging"
    base = data_dir / ".incomplete"
    if op == "patch" and "content_root" not in kwargs:
        raise ValueError("missing content root")
    if op in ("link", "usage", "patch") and "content_root" in kwargs:
        root = Path(kwargs.pop("content_root"))
        if (root.parent not in (base, base.parent) or root.name in ("", ".", "..")
                or any(root.name != f["name"].split("/")[0] for f in items)):
            raise ValueError("unexpected qBittorrent content root")
        base = root.parent
        kwargs["torrent_root"] = root.name
    cmd = ssh_command() + ["python3 -c " + shlex.quote(RUNNER)] if remote else [sys.executable, "-c", RUNNER]
    functions = (safe_name, safe, validate_ranges, verified, copy_extents, patch_files, pull_files, worker)
    job = dict(
        op=op,
        hash=h,
        items=items,
        staging=str(staging),
        base=str(base),
        remote=remote,
        webdav_url=ps.DEFAULT_WEBDAV_URL,
        source=Path(ps.__file__).read_text() if op in ("pull", "ranges") else "",
        worker="\n".join(inspect.getsource(fn) for fn in functions),
        **kwargs,
    )
    result = subprocess.run(
        cmd, input=json.dumps(job), text=True, capture_output=True, check=False,
        timeout=1800 if op in ("pull", "ranges", "patch") else 45,
    )
    if result.returncode:
        raise RuntimeError(f"{machine} {op} worker error {result.returncode}")
    return json.loads(result.stdout)
