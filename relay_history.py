"""User-facing probe history and immutable, hash-checked qB metadata exports."""

import datetime
import json
import os
from pathlib import Path
import tempfile

import relay_policy as policy


def atomic(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as out:
        tmp = Path(out.name)
        try:
            out.write(data)
            out.flush()
            os.fsync(out.fileno())
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)


def archive(root, client, task, room):
    import libtorrent as lt

    h = task["btih"]
    if not policy.valid_hash(h):
        raise ValueError("invalid metadata ID")
    folder = root / "probe_metadata"
    folder.mkdir(mode=0o700, exist_ok=True)
    if folder.resolve() != folder:
        raise ValueError("unsafe metadata directory")
    folder.chmod(0o700)
    dest = folder / (h + ".torrent")
    if dest.is_symlink():
        raise ValueError("unsafe metadata path")
    if dest.is_file() and task.get("metadata_file") == str(dest.relative_to(root)):
        return
    cached = dest.is_file()
    raw = dest.read_bytes() if cached else client.get_bytes("/api/v2/torrents/export?hash=" + h)
    ti = lt.torrent_info(lt.bdecode(raw))
    if str(ti.info_hash()) != h:
        raise ValueError("qB export hash mismatch")
    if not cached:
        if room < len(raw) + 4096:
            raise RuntimeError("insufficient metadata space")
        atomic(dest, raw)
    task.update(
        metadata_file=str(dest.relative_to(root)),
        metadata_archived_ts=dest.stat().st_mtime,
        metadata_bytes=len(raw),
    )


def stamp(ts):
    if ts is None:
        return None
    return datetime.datetime.fromtimestamp(ts).isoformat(" ", timespec="seconds")


def render(root, ledger, active, probes):
    rows = []
    for r in ledger:
        if r.get("end_reason") == "进行中" and r["btih"] in active:
            continue
        rows.append(
            dict(
                name=r["name"],
                btih=r["btih"],
                added=r.get("probe_added_at")
                or (r.get("started_at") if r.get("end_reason", "").startswith("拒绝") else None),
                ready=r.get("metadata_ready_at"),
                archived=r.get("metadata_archived_at"),
                last=r["timestamp"],
                status=r["end_reason"],
                situation=r.get("start_situation"),
                source=r.get("anna_torrent_url"),
                magnet=r.get("magnet_link"),
            )
        )
    for h, task in [*active.items(), *probes.items()]:
        status = (
            "救种中 · " + "+".join(task["machines"])
            if h in active
            else (
                ("BT 先下 · 不用网盘" if task.get("bt_wanted") else "等待 BT 名额/可用片")
                if task.get("meta_ready_ts")
                else "等待元数据"
            )
        )
        rows.append(
            dict(
                name=task["name"],
                btih=h,
                added=stamp(task.get("added_ts")),
                ready=stamp(task.get("meta_ready_ts")),
                archived=stamp(task.get("metadata_archived_ts")),
                last=None,
                status=status,
                situation=task.get("start_situation"),
                source=task.get("torrent_url"),
                magnet=task.get("magnet"),
            )
        )
    lines = [
        "# 元数据与探测历史",
        "",
        "上方为当前任务，下方为历史记录。时间为本机时间。元数据就绪指确认拿到完整文件列表并设为零下载。",
        "本地副本是按完整 InfoHash 核实的 qB 导出文件，不是书籍数据。相同哈希共用一份；历史时间未留存则显示“—”。",
        "",
        "| 种子 | 加入探测 | 元数据就绪 | 首次存档 | 状态 / 结束原因 | 结束时间 | 本地 .torrent | 安娜来源 | 最近记录 | InfoHash |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in reversed(rows):
        h = r["btih"]
        f = root / "probe_metadata" / (h + ".torrent")
        r["metadata_file"] = str(f.relative_to(root)) if policy.valid_hash(h) and f.is_file() else None
        if r["metadata_file"]:
            r["archived"] = stamp(f.stat().st_mtime)
        else:
            r["archived"] = None
        local = f"[打开副本](<{r['metadata_file']}>)" if r["metadata_file"] else "无副本"
        source = f"[原种](<{r['source']}>)" if str(r.get("source")).startswith("https://") else ""
        magnet = r.get("magnet") or "magnet:?xt=urn:btih:" + h
        links = f"{source} [磁链](<{magnet}>)"
        cells = [
            r["name"],
            r["added"],
            r["ready"],
            r["archived"],
            r["status"],
            r["last"],
            local,
            links,
            r["situation"],
            h,
        ]
        lines.append("| " + " | ".join(str(x or "—").replace("|", "%7C").replace("\n", " ") for x in cells) + " |")
    for name, text in [
        ("probe_history.md", "\n".join(lines) + "\n"),
        ("probe_history.jsonl", "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows)),
    ]:
        path = root / name
        data = text.encode()
        if not path.exists() or path.read_bytes() != data:
            atomic(path, data)
