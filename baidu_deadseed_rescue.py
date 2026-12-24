#!/usr/bin/env python3
"""Fetch a verified complete copy from a configured OpenList source or request reindexing."""

import argparse
import os
import tempfile
from pathlib import Path

import relay_baidu as bd
import relay_supply as supply


def pull(h, index, destination):
    """Use only the configured torrent and a fresh inventory. Never replace a local file."""
    cfg = bd.settings()
    metadata_path = cfg.get("torrent_files", {}).get(h)
    if not metadata_path or not bd.permitted(h, {}, cfg):
        raise PermissionError("configure an authorized torrent_files entry first")
    _, files = supply.metadata(h, metadata_path)
    if not 0 <= index < len(files):
        raise ValueError("file index outside torrent")
    file = files[index]
    name = bd.book(file)
    destination = Path(destination).absolute()
    if (
        destination.is_symlink()
        or destination.exists()
        or destination.parent.resolve(strict=True) != destination.parent
    ):
        raise FileExistsError("expected a new file under an existing non-symlink directory")
    if any(destination.is_relative_to(root) for root in (bd.config.DATA_DIR, bd.config.STATE_DIR)):
        raise PermissionError("refusing to write into managed data or staging")
    record = supply.SupplyManager().discover(h, [file]).get(name)
    if not record:
        raise FileNotFoundError("no matching authorized complete copy")
    meter = bd.ps.BatchMeter(None, file["size"])
    data = bd.Reader().read(
        h,
        file,
        meter,
        lambda: bd.settings() == cfg,
        remote_dir=record["base"],
        filename=record["filename"],
    )
    with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as tmp:
        temp = Path(tmp.name)
        try:
            tmp.write(data)
            tmp.flush()
            os.fsync(tmp.fileno())
            if bd.settings() != cfg:
                raise PermissionError("configuration changed")
            os.link(temp, destination)
        finally:
            temp.unlink(missing_ok=True)
    return meter.pulled


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--btih", required=True, help="whitelisted v1 torrent hash")
    parser.add_argument(
        "--pull",
        type=int,
        metavar="INDEX",
        help="download one complete book by zero-based torrent index",
    )
    parser.add_argument(
        "--output", type=Path, help="new local filename, outside qB and relay data directories"
    )
    parser.add_argument(
        "--notify-supply", action="store_true", help="notify a running auto_sync scheduler"
    )
    args = parser.parse_args(argv)
    if not bd.policy.valid_hash(args.btih):
        parser.error("invalid v1 infohash")
    if (args.pull is None) != (args.output is None):
        parser.error("--pull INDEX and --output FILE must be supplied together")
    if args.pull is None and not args.notify_supply:
        parser.error("choose --pull or --notify-supply")
    try:
        if args.pull is not None:
            n = pull(args.btih, args.pull, args.output)
            print(f"Complete book verified: {n} bytes")
        if args.notify_supply:
            supply.request_refresh(args.btih)
            print("Inventory refresh requested")
    except (ValueError, OSError, RuntimeError, bd.ET.ParseError) as exc:
        parser.exit(1, f"OpenList operation failed: {type(exc).__name__}\n")


if __name__ == "__main__":
    main()
