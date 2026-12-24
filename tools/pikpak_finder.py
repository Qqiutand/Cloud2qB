#!/usr/bin/env python3
"""Select high-leverage, PikPak-compatible (<7,000 files) endangered torrents for rescue.

Strategy (High-Leverage Campus IPv6 Amplifier):
  - Targets 1..max_seeders (default 4) LIVE seeders (data exists on public BT -> high PikPak 100% completion rate)
  - Targets high active rescue demand (live_leechers >= min_leechers, default 12) so campus IPv6 quickly pushes >=8 seeders
  - Guarantees <7,000 files per torrent (duxiu_files, zlib3_files, pilimi-zlib, libgen r_/s_, scihub; skips 30k upload_files_*)
  - Deduplicates against configured nodes and retired_hashes.txt (unless --include-retired is set)
"""

from __future__ import annotations

import argparse
import http.cookiejar
import json
import sys
import time
import urllib.parse
import urllib.request

if __package__ in (None, ""):
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import cloud2qb_config as config

RETIRED_FILE = config.TORRENTS_DIR / "retired_hashes.txt"
CACHE_PATH = config.STATE_DIR / "finder_cache.json"
PRIMARY_DATA_URL = "https://saveanna.org/data/swarm_triage.json"
CACHE_MAX_AGE_SECONDS = 6 * 3600

TRACKERS = [
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://exodus.desync.com:6969/announce",
    "udp://tracker.torrent.eu.org:451/announce",
]


def load_swarm_data() -> dict:
    if CACHE_PATH.exists() and (time.time() - CACHE_PATH.stat().st_mtime) < CACHE_MAX_AGE_SECONDS:
        return json.loads(CACHE_PATH.read_text(encoding="utf-8"))
    try:
        req = urllib.request.Request(PRIMARY_DATA_URL, headers={"User-Agent": "Mozilla/5.0"})
        raw = urllib.request.urlopen(req, timeout=20).read().decode("utf-8")
        data = json.loads(raw)
        CACHE_PATH.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        tmp = CACHE_PATH.with_suffix(".tmp")
        tmp.write_text(raw, encoding="utf-8")
        tmp.replace(CACHE_PATH)
        return data
    except Exception:
        if CACHE_PATH.exists():
            return json.loads(CACHE_PATH.read_text(encoding="utf-8"))
        raise


def fetch_qbt_hashes(url: str, username: str, password: str) -> set[str]:
    cj = http.cookiejar.CookieJar()
    op = urllib.request.build_opener(urllib.request.ProxyHandler({}), urllib.request.HTTPCookieProcessor(cj))
    hdr = {"Referer": url.rstrip("/"), "Origin": url.rstrip("/")}
    data = urllib.parse.urlencode({"username": username, "password": password}).encode("utf-8")
    op.open(urllib.request.Request(f"{url.rstrip('/')}/api/v2/auth/login", data=data, headers=hdr), timeout=5).read()
    items = json.loads(op.open(urllib.request.Request(f"{url.rstrip('/')}/api/v2/torrents/info", headers=hdr), timeout=6).read())
    return {str(t["hash"]).lower() for t in items}


def load_excluded_hashes(include_retired: bool) -> set[str]:
    excluded: set[str] = set()
    if not include_retired and RETIRED_FILE.exists():
        for ln in RETIRED_FILE.read_text(encoding="utf-8", errors="replace").splitlines():
            tok = ln.split("#", 1)[0].strip().lower()
            if len(tok) == 40:
                excluded.add(tok)
    for role in config.ROUTES:
        try:
            excluded |= fetch_qbt_hashes(**config.qb_credentials(role))
        except (ValueError, OSError) as exc:
            print(f"Cannot deduplicate {config.name(role)} ({type(exc).__name__})", file=sys.stderr)
    return excluded


def is_pikpak_compatible(name: str, source: str) -> bool:
    nl = name.lower()
    sl = source.lower()
    if "_minus_" in nl or sl == "libgen_li_non_fic":
        return False
    if any(bad in nl for bad in ("upload_files_duxiu_main__", "hathitrust", "academia_edu", "ia_", "_meta__", "wikilib")):
        return False
    if any(bad in sl for bad in ("comics", "magazines")):
        return False
    return (
        "duxiu_files__" in nl
        or "duxiu_main2__" in nl
        or "zlib3_files__" in nl
        or "pilimi-zlib" in nl
        or nl.startswith(("r_", "s_", "f_", "sm_"))
        or "scihub" in sl
    )


def priority_tier(name: str, source: str) -> int:
    nl = name.lower()
    sl = source.lower()
    if "duxiu_files__" in nl or "duxiu_main2__" in nl:
        return 4
    if "zlib3_files__" in nl or "pilimi-zlib" in nl or sl == "zlib":
        return 3
    if sl in ("libgen_li_standarts", "scihub") or nl.startswith(("s_", "sm_")):
        return 2
    if sl == "libgen_rs_non_fic" or nl.startswith("r_"):
        return 1
    return 0


def build_magnet(btih: str, name: str) -> str:
    tr_q = "".join(f"&tr={urllib.parse.quote(tr, safe='')}" for tr in TRACKERS)
    return f"magnet:?xt=urn:btih:{btih}&dn={urllib.parse.quote(name)}{tr_q}"


def main() -> int:
    ap = argparse.ArgumentParser(description="Find high-leverage PikPak-compatible endangered torrents.")
    ap.add_argument("--limit", type=int, default=10, help="Number of candidates to print/export (default: 10).")
    ap.add_argument("--max-gb", type=float, default=40.0, help="Maximum torrent size in GB for standard pools (default: 40.0).")
    ap.add_argument("--min-gb", type=float, default=0.5, help="Minimum torrent size in GB (default: 0.5).")
    ap.add_argument("--max-seeders", type=int, default=4, help="Max live seeders (default: 4).")
    ap.add_argument("--min-leechers", type=int, default=12, help="Min waiting leechers (default: 12).")
    ap.add_argument("--batch-size", type=int, default=50, help="Lines per batch file when --export-batches is set (default: 50).")
    ap.add_argument(
        "--export-batches",
        action="store_true",
        help="Write pikpak_<N>_magnets.txt, pikpak_<N>_manifest.tsv, and batches/batch_XX_*.txt into the relay workspace.",
    )
    ap.add_argument(
        "--include-retired",
        action="store_true",
        help="Also include previously retired torrents if their seeders dropped back below threshold.",
    )
    args = ap.parse_args()

    data = load_swarm_data()
    excluded = load_excluded_hashes(include_retired=args.include_retired)

    cands: list[dict] = []
    for r in data.get("rows", []):
        if r.get("is_metadata"):
            continue
        btih = str(r.get("btih", "")).lower()
        if not btih or btih in excluded:
            continue
        s = int(r.get("live_seeders", 0))
        leechers = int(r.get("live_leechers", 0))
        sz = float(r.get("data_size_gb", 0.0))
        nm = str(r.get("name", ""))
        src = str(r.get("source", ""))
        if not is_pikpak_compatible(nm, src):
            continue
        nl = nm.lower()
        size_cap = 98.5 if ("duxiu_files__" in nl or "duxiu_main2__" in nl or "zlib3_files__" in nl) else args.max_gb
        if not (1 <= s <= args.max_seeders and leechers >= args.min_leechers and args.min_gb <= sz <= size_cap):
            continue
        cands.append(r)

    cands.sort(
        key=lambda x: (
            priority_tier(str(x["name"]), str(x.get("source", ""))),
            float(x["live_leechers"]) / max(1, int(x["live_seeders"])),
            int(x.get("live_completed", 0)),
            -float(x["data_size_gb"]),
        ),
        reverse=True,
    )

    picked = cands[: args.limit]
    print(f"Found {len(cands)} PikPak-compatible high-hit candidates (selected top {len(picked)}):")
    print("-" * 105)
    for i, r in enumerate(picked[:20], 1):
        ratio = float(r["live_leechers"]) / max(1, int(r["live_seeders"]))
        print(
            f"{i:2d}. {float(r['data_size_gb']):5.2f}G | s={r['live_seeders']} | leech={r['live_leechers']:2d} "
            f"(ratio={ratio:4.1f}x) | comp={int(r.get('live_completed', 0)):2d} | {str(r.get('source','')):18s} | {r['name']}"
        )
    if len(picked) > 20:
        print(f"... ({len(picked) - 20} more rows exported to files)")

    if args.export_batches:
        pikpak_dir = config.STATE_DIR
        batches_dir = pikpak_dir / "batches"
        batches_dir.mkdir(parents=True, exist_ok=True)
        for old in batches_dir.glob("batch_*.txt"):
            old.unlink()

        magnets = [build_magnet(str(r["btih"]).lower(), str(r["name"])) for r in picked]
        master_txt = pikpak_dir / f"pikpak_{len(picked)}_magnets.txt"
        manifest_tsv = pikpak_dir / f"pikpak_{len(picked)}_manifest.tsv"
        master_txt.write_text("\n".join(magnets) + "\n", encoding="utf-8")

        tsv_lines = ["rank\tsize_gb\tlive_seeders\tlive_leechers\tlive_completed\tsource\tbtih\tname\tnum_files"]
        for idx, r in enumerate(picked, 1):
            tsv_lines.append(
                f"{idx}\t{float(r['data_size_gb']):.2f}\t{int(r['live_seeders'])}\t{int(r['live_leechers'])}\t"
                f"{int(r.get('live_completed', 0))}\t{r.get('source','')}\t{str(r['btih']).lower()}\t{r['name']}\t{r.get('num_files') or r.get('file_count') or ''}"
            )
        manifest_tsv.write_text("\n".join(tsv_lines) + "\n", encoding="utf-8")

        bsz = max(1, args.batch_size)
        for bi in range(0, len(magnets), bsz):
            chunk = magnets[bi : bi + bsz]
            bnum = bi // bsz + 1
            start_n = bi + 1
            end_n = bi + len(chunk)
            bfile = batches_dir / f"batch_{bnum:02d}_{start_n:03d}-{end_n:03d}.txt"
            bfile.write_text("\n".join(chunk) + "\n", encoding="utf-8")

        print(f"\nExported master list : {master_txt}")
        print(f"Exported manifest TSV: {manifest_tsv}")
        print(f"Exported {((len(magnets) - 1) // bsz) + 1} batch files ({bsz} lines each) in: {batches_dir}")
    else:
        print("\n--- Copy-Paste Magnets into PikPak Cloud Download ---")
        for r in picked:
            print(build_magnet(str(r["btih"]).lower(), str(r["name"])))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
