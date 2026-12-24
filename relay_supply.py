"""Discover complete-copy candidates. Only the main loop mutates live tasks."""

import json
import time
from pathlib import Path

import relay_baidu as bd


def metadata(h, path):
    """Load only an explicitly configured torrent, never search other directories."""
    import libtorrent as lt

    path = Path(path)
    if (
        path.is_symlink()
        or not path.is_file()
        or path.stat().st_size > 32 * bd.policy.MIB
    ):
        raise ValueError("unsafe metadata")
    ti = lt.torrent_info(str(path))
    if str(ti.info_hashes().v1) != h or not 0 < ti.num_files() <= 7000:
        raise ValueError("metadata identity mismatch")
    fs = ti.files()
    return ti, [
        dict(index=i, name=fs.file_path(i), size=fs.file_size(i))
        for i in range(ti.num_files())
    ]


def complete_copy(h, name, size, base, filename, cfg):
    """Provider contract: a candidate must be an existing authorized DAV file.

    No opaque URLs, tokens or claims of possession. The reader still verifies
    the whole file and the BT piece before publishing anything.
    """
    if (
        not bd.approved(h, base, cfg)
        or not isinstance(filename, str)
        or not bd._safe_book_filename(filename)
        or Path(filename).stem.lower() != name
        or type(size) is not int
        or not 0 < size <= bd.BOOK_MAX
    ):
        raise ValueError("invalid complete-copy location")
    return dict(size=size, base=base, filename=filename)


def request_refresh(h):
    """Notify the daemon AFTER a provider has deposited a complete copy.

    This signal never grants access, names a file, or starts a download.
    The daemon re-enumerates authorized locations with its own credentials.
    """
    cfg = bd.settings()
    if not cfg.get("auto_sync") or not bd.permitted(h, {}, cfg):
        raise PermissionError("unauthorized inventory notification")
    root = bd.ps.PIKPAK_DIR
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    bd.history.atomic(root / ".bd-refresh", h.encode("ascii"))


class SupplyManager:
    def __init__(self, cfg=None):
        self._override = cfg
        self.index_path = bd.ps.PIKPAK_DIR / "baidu_supply_index.json"
        self.index = self._load_index()

    @property
    def cfg(self):
        return bd.settings() if self._override is None else self._override

    def _load_index(self):
        try:
            raw = json.loads(self.index_path.read_text())
            if isinstance(raw, dict) and isinstance(raw.get("books"), dict):
                return raw
        except (OSError, ValueError):
            pass
        return {}

    def save(self):
        self.index_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        bd.history.atomic(
            self.index_path, json.dumps(self.index, sort_keys=True).encode()
        )

    def consume_refresh(self):
        marker = self.index_path.parent / ".bd-refresh"
        try:
            if marker.is_symlink() or not marker.is_file() or marker.stat().st_size != 40:
                return None
            h = marker.read_text(encoding="ascii")
            marker.unlink()
        except (OSError, UnicodeError):
            return None
        return h if bd.permitted(h, {}, self.cfg) else None

    def ensure_dirs(self, excluded=()):
        cfg = self.cfg
        if not cfg.get("auto_mkdir"):
            return 0
        root = bd.root_dir(cfg)
        existing = {
            bd.unquote(bd.urlsplit(n.findtext("{DAV:}href", "")).path).rstrip("/")
            for n in bd.listing(cfg, root.rstrip("/"))
            if n.find(".//{DAV:}collection") is not None
        }
        created = 0
        for h in sorted(set(cfg.get("allowed_hashes", ())) - set(excluded)):
            path = root + h
            if (
                not bd.permitted(h, {}, cfg)
                or bd.remote_dir_for(h, cfg) != path
                or "/dav" + path in existing
            ):
                continue
            try:
                bd.mkdir(path, self.cfg)
                created += 1
            except bd.HTTPError as exc:
                if exc.code != 405:
                    raise
        return created

    def discover(self, h, files, now=None):
        cfg = self.cfg
        if not files or not bd.permitted(h, {}, cfg):
            return {}
        task = dict(
            btih=h, cloud_source=bd.SOURCE, remote_dir=bd.remote_dir_for(h, cfg)
        )
        books = bd.inventory(task, files)
        return {
            n: complete_copy(
                h, n, size, task["book_dirs"][n], task["book_files"][n], cfg
            )
            for n, size in books.items()
        }

    def sync(self, tasks, now=None, excluded=()):
        now = time.time() if now is None else now
        cfg = self.cfg
        created = self.ensure_dirs(excluded)
        rows = {}
        for h in sorted(
            (set(tasks) | set(cfg.get("torrent_files", {}))) - set(excluded)
        ):
            if not bd.permitted(h, {}, cfg):
                continue
            files = tasks.get(h)
            if not files:
                path = cfg.get("torrent_files", {}).get(h)
                if not path:
                    continue
                _, files = metadata(h, path)
            found = self.discover(h, files, now)
            if found:
                rows[h] = dict(found=found, checked_at=now, complete=len(found))
        if cfg != self.cfg:
            raise PermissionError("configuration changed during discovery")
        self.index = dict(books=rows, checked_at=now)
        self.save()
        return created, sum(row["complete"] for row in rows.values())

    def ready(self, cfg):
        if time.time() - self.index.get("checked_at", 0) > 2 * cfg.get(
            "auto_sync_seconds", 120
        ):
            return set()
        return {
            h
            for h, row in self.index.get("books", {}).items()
            if bd.permitted(h, {}, cfg)
            and any(bd.approved(h, r.get("base"), cfg) for r in row["found"].values())
        }

    def apply(self, task, files):
        cfg = self.cfg
        h = task["btih"]
        bd.clear_books(task)
        if not bd.permitted(h, task, cfg):
            return False
        found = self.index.get("books", {}).get(h, {}).get("found", {})
        books, names, dirs, indexes = {}, {}, {}, []
        for f in files:
            try:
                n = bd.book(f)
                rec = found[n]
                if rec["size"] != f["size"]:
                    continue
                complete_copy(h, n, f["size"], rec["base"], rec["filename"], cfg)
            except (KeyError, TypeError, ValueError):
                continue
            books[n], names[n], dirs[n] = f["size"], rec["filename"], rec["base"]
            indexes.append(f["index"])
        if not books:
            return False
        if not bd.enabled(task):
            task["bd_remote_dir"] = bd.remote_dir_for(h, cfg)
        task.update(books=books, book_files=names, book_dirs=dirs, book_indexes=indexes)
        return True
