"""Short-lived, upload-only libtorrent peer for verified v1 pieces.

Call feed in a worker thread. Each invocation owns an independent listener,
.part file and deadline; only the receiver can write its torrent's data.
"""

from __future__ import annotations

from collections.abc import Iterable
import hashlib
import os
import stat
import tempfile
import time
from itertools import chain
from pathlib import Path

import libtorrent as lt

import cloud2qb_config as config

# Never fall back to wildcard interfaces or whole subnets.
_ROUTES = config.ROUTES
_MAX_SCRATCH = 128 * 1024**2  # payload slots per call, plus libtorrent's partfile index


class FeedResult(list[int]):
    """qB-confirmed IDs; served_ids additionally have local payload upload evidence."""

    def __init__(self, confirmed=(), served=()):
        super().__init__(confirmed)
        self.served_ids = [i for i in self if i in served]


def _session_params(bind, peer, dial=False):
    allowed = lt.ip_filter()
    allowed.add_rule("0.0.0.0", "255.255.255.255", 1)
    allowed.add_rule("::", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", 1)
    allowed.add_rule(peer, peer, 0)
    params = lt.session_params()
    params.ip_filter = allowed  # applied before the listener opens
    params.settings = {
        "listen_interfaces": f"{bind}:0",
        "outgoing_interfaces": bind,
        "listen_system_port_fallback": False,
        "enable_ip_notifier": False,
        "enable_outgoing_tcp": dial,
        "enable_outgoing_utp": False,
        "enable_incoming_utp": False,
        "enable_upnp": False,
        "enable_natpmp": False,
        "enable_lsd": False,
        "enable_dht": False,
        "dht_bootstrap_nodes": "",
        "webtorrent_stun_server": "",
        "connections_limit": 2,
        "aio_threads": 2,
        # One alert per 16 KiB block; the default queue overflows at 32 MiB.
        "alert_queue_size": 16384,
        "alert_mask": lt.alert_category.error | lt.alert_category.status | lt.alert_category.upload,
    }
    return params


def _metadata(h, raw_torrent):
    # Preserve the exact hashed bytes but discard every top-level discovery
    # source (including trackers, nodes, HTTP seeds and URL lists).
    try:
        info = lt.torrent_info(raw_torrent).info_section()
        ti = lt.torrent_info(b"d4:info" + info + b"e")
    except (ValueError, RuntimeError):
        return None
    hashes = ti.info_hashes()
    if not hashes.has_v1() or str(hashes.v1) != h or ti.piece_length() > _MAX_SCRATCH:
        return None
    layout = ti.layout()
    if any(layout.file_flags(i) & lt.file_flags_t.flag_symlink for i in range(ti.num_files())):
        return None
    return ti


def _torrent_params(ti, scratch):
    params = lt.add_torrent_params()
    params.ti = ti
    params.save_path = scratch
    params.storage_mode = lt.storage_mode_t.storage_mode_sparse
    # Zero priorities keep even a late piece of a huge file in the small
    # partfile. Don't let metadata choose any paths in the scratch directory.
    params.renamed_files = {i: str(i) for i in range(ti.num_files())}
    f = lt.torrent_flags
    params.flags = (
        f.apply_ip_filter
        | f.upload_mode
        | f.default_dont_download
        | f.disable_dht
        | f.disable_lsd
        | f.disable_pex
        | f.override_trackers
        | f.override_web_seeds
    )
    return params


def _sidecars(ti, jobs, path):
    seen = set()
    for job in jobs:
        if not isinstance(job, dict):
            continue
        i = job.get("piece")
        if type(i) is not int or not 0 <= i < ti.num_pieces() or i in seen:
            continue
        size = ti.piece_size(i)
        digest = ti.hash_for_piece(i)
        if (
            type(job.get("length")) is not int
            or job["length"] != size
            or not isinstance(job.get("digest"), str)
            or job["digest"].lower() != digest.hex()
        ):
            continue
        try:
            fd = os.open(path / f".verified-{i}", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, "rb") as fp:
                st = os.fstat(fd)
                if not stat.S_ISREG(st.st_mode) or st.st_size != size:
                    continue
                data = fp.read(size + 1)
        except OSError:
            continue
        if len(data) == size and hashlib.sha1(data).digest() == digest:
            seen.add(i)
            yield i, data
            if len(seen) >= _MAX_SCRATCH // ti.piece_length():
                break


def _ready(session, bind, deadline):
    port = None
    checked = False
    while time.monotonic() < deadline:
        for alert in session.pop_alerts():
            if isinstance(alert, lt.listen_succeeded_alert) and alert.socket_type == lt.socket_type_t.tcp:
                if alert.address != bind:
                    return None
                port = alert.port
            elif isinstance(alert, lt.torrent_checked_alert):
                checked = True
            elif isinstance(alert, (lt.listen_failed_alert, lt.torrent_error_alert)):
                return None
        if port and checked:
            return f"{bind}:{port}"
        time.sleep(0.02)
    return None


def _served(session, handle, ti, partial_ids=()):
    # block_uploaded_alert only means queued, not sent. Require all blocks
    # and enough actual payload bytes for the entire queue, including repeats.
    # For stalled partial pieces (qB pieceState==1), require at least one
    # genuinely uploaded block from this sidecar.
    status = handle.status(0)
    block_size = status.block_size
    blocks = {}
    queued = 0
    for alert in session.pop_alerts():
        if isinstance(alert, lt.alerts_dropped_alert):
            return set()
        if isinstance(alert, lt.block_uploaded_alert):
            i, block = alert.piece_index, alert.block_index
            blocks.setdefault(i, set()).add(block)
            queued += min(block_size, ti.piece_size(i) - block * block_size)
    if not block_size or status.total_payload_upload < queued:
        return set()
    return {
        i
        for i, sent in blocks.items()
        if len(sent) * block_size >= ti.piece_size(i)
        or (i in partial_ids and len(sent) > 0)
    }


def _transfer(cli, h, ti, pieces, scratch, route, deadline, receiver_port, partial_ids=()):
    bind, peer = route
    session = lt.session(_session_params(bind, peer, receiver_port is not None))
    try:
        handle = session.add_torrent(_torrent_params(ti, scratch))
        endpoint = _ready(session, bind, deadline)
        if not endpoint:
            return FeedResult()
        offered = []
        # DAV can take longer than a BT handshake. Time waiting for the next
        # verified item is not a transport timeout for earlier items.
        producer_start = time.monotonic()
        for i, data in pieces:
            deadline += time.monotonic() - producer_start
            if time.monotonic() >= deadline:
                break
            handle.add_piece(i, data, 0)
            while not handle.have_piece(i):
                if time.monotonic() >= deadline or handle.status(0).errc.value():
                    break
                time.sleep(0.02)
            if time.monotonic() >= deadline or not handle.have_piece(i):
                break
            if not offered:
                # Direct private handshake avoids qB retaining an obsolete port
                # for the same IP. The only permitted address is the pinned qB.
                if receiver_port is not None:
                    handle.connect_peer((peer, receiver_port))
                else:
                    cli.post_form("/api/v2/torrents/addPeers", {"hashes": h, "peers": endpoint})
            offered.append(i)
            producer_start = time.monotonic()
        deadline += time.monotonic() - producer_start
        confirmed = []
        while offered:
            states = cli.get_json("/api/v2/torrents/pieceStates?hash=" + h)
            if isinstance(states, list):
                confirmed = [i for i in offered if i < len(states) and states[i] == 2]
                if len(confirmed) == len(offered):
                    break
            if time.monotonic() >= deadline:
                break
            time.sleep(min(0.25, max(0, deadline - time.monotonic())))
        return FeedResult(confirmed, _served(session, handle, ti, partial_ids))
    finally:
        # Destroy the session (including its disk threads) before removing scratch.
        del session


def feed(
    cli,
    h,
    raw_torrent: bytes,
    jobs: Iterable[dict],
    path: Path,
    workdir: Path,
    timeout=40,
    *,
    receiver_port=None,
    partial_ids=(),
) -> list[int]:
    """Offer currently available sidecars without waiting for missing files.

    A streaming iterable may yield successive ready files on the same connection. The timeout covers the worker's
    polling; individual qB requests use the client's own network timeout.
    """
    if receiver_port is not None and (type(receiver_port) is not int or not 0 < receiver_port <= 65535):
        raise ValueError("invalid receiving port")
    route = _ROUTES.get(cli.label)
    if not route or timeout <= 0 or not jobs or not isinstance(raw_torrent, bytes):
        return FeedResult()
    ti = _metadata(h, raw_torrent)
    if ti is None or path.resolve() != path.absolute():
        return FeedResult()
    pieces = _sidecars(ti, jobs, path)
    first = next(pieces, None)
    deadline = time.monotonic() + timeout
    if first is None:
        return FeedResult()

    workdir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="relay-hot-", dir=workdir) as scratch:
        return _transfer(
            cli, h, ti, chain([first], pieces), scratch, route, deadline, receiver_port, set(partial_ids)
        )
