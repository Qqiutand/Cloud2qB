"""Mode B fast finish: fetch only full interior pieces of selected files.
Never commit a CDN response unless it matches the torrent's own v1 piece hash.
"""

from __future__ import annotations

import pikpak_supplement as ps
from tools import relay_batch as batch
import relay_policy as policy


def pieces(cli, a, items, focus):
    import libtorrent as lt

    h = a["btih"]
    ti = lt.torrent_info(lt.bdecode(cli.get_bytes("/api/v2/torrents/export?hash=" + h)))
    if str(ti.info_hash()) != h or not policy.valid_hash(h):
        raise ValueError("metadata mismatch")
    fs = ti.layout()
    size = ti.piece_length()
    jobs = []
    for f in items:
        idx = f["index"]
        if (
            idx == a["sentinel_idx"]
            or not batch.safe_name(f["name"])
            or fs.file_path(idx) != f["name"]
            or fs.file_size(idx) != f["size"]
        ):
            raise ValueError("invalid selection")
        start = fs.file_offset(idx)
        for i in range((start + size - 1) // size, (start + f["size"]) // size):
            if i in focus and (len(jobs) + 1) * size <= 500 * policy.MIB:
                jobs.append(
                    dict(
                        index=idx,
                        name=f["name"],
                        size=f["size"],
                        piece=i,
                        offset=i * size - start,
                        length=size,
                        digest=ti.hash_for_piece(i).hex(),
                    )
                )
    return jobs


def stage(h):
    if not policy.valid_hash(h):
        raise ValueError("bad staging id")
    path = ps.PIKPAK_DIR / "_staging" / h
    if path.resolve() != path:
        raise ValueError("unsafe stage")
    return path


def sidecar(h, job):
    return stage(h) / (".verified-" + str(int(job["piece"])))


verified = batch.verified
copy_extents = batch.copy_extents


def pull(h, folder, auth, jobs):
    """Compatibility entry point for the unmetered local planner."""
    items = {p["index"]: p for j in jobs for p in j.get("parts", [j])}
    return batch.run("local", "ranges", h, list(items.values()), ranges=jobs, auth=auth, folder=folder)


def patch(h, root, items, jobs, states):
    """Legacy caller expects an integer and ValueError on invalid sidecars."""
    try:
        result = batch.run("local", "patch", h, items, ranges=jobs, states=states, content_root=root)
    except RuntimeError as exc:
        raise ValueError("invalid patch") from exc
    return result["patched"]
