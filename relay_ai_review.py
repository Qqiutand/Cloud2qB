"""Optional OpenAI-compatible multimodal reviewer & permanent Before/After visual archive generator.

- Reads credentials only from Cloud2qB configuration or environment.
- Renders qBittorrent-style Peer Table + Piece Availability Bar PNG snapshots via Pillow.
- Provides two AI review gates using `deepseek-flash`:
  1. `review_admit(...)`: judges whether a candidate swarm is worth rescuing from multi-frame metadata + snapshot PNG.
  2. `review_pause(...)`: triggered after 10 consecutive 0-speed / stalled snapshots to judge whether to pause/release or continue.
- Maintains a permanent, human-readable Before/After work archive (`relay/RESCUE_ARCHIVE_REPORT.md`)
  with embedded start/review/end PNG snapshots and per-peer progress tables so history stays visible
  long after completed torrents are deleted from qBittorrent.
"""

from __future__ import annotations

import base64
import datetime
import io
import ipaddress
import json
import os
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

import relay_policy as policy

import cloud2qb_config as config

PIKPAK_DIR = config.STATE_DIR
SNAPSHOT_DIR = PIKPAK_DIR / "snapshots"
AI_REVIEWS_JSONL = PIKPAK_DIR / "ai_reviews.jsonl"
ARCHIVE_JSONL = PIKPAK_DIR / "archive_records.jsonl"
ARCHIVE_MD = PIKPAK_DIR / "RESCUE_ARCHIVE_REPORT.md"

ZERO_FRAME_INTERVAL = 15.0  # seconds between consecutive 0-speed frames
ZERO_FRAME_TARGET = 10      # require 10 consecutive 0-speed frames before pause review
ZERO_SPEED_THRESHOLD = 4 * 1024  # <= 4 KiB/s counts as 0-speed frame
AI_RETRY_COOLDOWN = 300.0   # wait 5 minutes after a "continue" verdict before re-asking

FLAGS_GLOSSARY = """qBittorrent / libtorrent 对端标志位（Flags）完整说明：
- D：我方正在从对方下载（我方感兴趣，且对方已解除阻塞 unchoked）。
- d：我方想从对方下载，但被对方阻塞（choked，对方当前没给我发数据）。
- U：我方正在向对方上传（对方感兴趣，且我方已解除阻塞）。
- u：对方想从我方下载，但我方当前阻塞了对方（排队等待上传槽位）。
- K：对方解除了对我的阻塞，但我方目前对对方没有兴趣（对方没有我需要的分片）。
- ?：我方解除了对对方的阻塞，但对方目前对我方没有兴趣（我方目前没有对方缺的分片）。
- O：乐观解阻塞（Optimistic Unchoke，定期试探性开放上传）。
- S：Snubbed（对方长时间未响应我方请求，传输极慢或卡死）。
- I：入站连接（对方主动连入我方端口，通常说明双方网络可达性较好）。
- H：通过 DHT 发现的节点。
- X：通过 PeX（节点交换）发现的节点。
- L：通过本地局域网发现（LSD）找到的节点。
- E：全程加密连接（PE/RC4）。
- e：仅握手阶段加密。
- P：使用 uTP（基于 UDP 的传输协议）。
【关键判读技巧】：
1. 看到国内/教育网节点（CN-EDU6 / CN-v6 / CN-v4）进度卡在 50%~99.9%，即使此刻标志为 `d H X`、`? H X` 或 `H X` 且上传为 `0 B/s`，很多时候只是因为「我方还没从网盘把他们缺的那几片热补进来」或刚连上还在等缺片，**绝不能只看一时 0 B/s 就误判为救不了**！
2. 反之，如果连续 10 帧里没有任何国内有效等待者（或者全员只有海外低进度 `d H X` / `0 B/s`、`0.0% metaseeder`、或之前高进度国内节点都已到 100% 离线、且我方已把缺片补进 qB 后连续 10 帧依然毫无上传请求），说明可以安全暂停释放名额。"""


def mask_ip(ip_str: str) -> str:
    clean = str(ip_str or "").strip().strip("[]")
    try:
        ip = ipaddress.ip_address(clean)
        if isinstance(ip, ipaddress.IPv6Address) and not ip.ipv4_mapped:
            net = ipaddress.IPv6Network((ip, 48), strict=False)
            return f"{net.network_address}/48"
        v4 = ip.ipv4_mapped if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped else ip
        parts = str(v4).split(".")
        return f"{parts[0]}.{parts[1]}.{parts[2]}.x"
    except ValueError:
        return "?"


def net_tag(peer: dict) -> str:
    ip = policy.peer_ip(peer)
    cc = str(peer.get("country_code") or "").upper()
    if ":" in ip:
        if ip.startswith(policy.EDU):
            return "CN-EDU6"
        if ip.startswith(policy.CN_V6):
            return "CN-v6"
        return f"{cc or 'INTL'}-v6"
    if cc == "CN" or policy.domestic(peer):
        return "CN-v4"
    return f"{cc or 'INTL'}-v4"


def fmt_bytes(n: float) -> str:
    val = float(n or 0)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(val) < 1024 or unit == "TiB":
            return f"{val:.1f} {unit}" if unit != "B" else f"{int(val)} B"
        val /= 1024.0
    return f"{val:.1f} TiB"


def fmt_speed(bps: float) -> str:
    return "0 B/s" if (bps or 0) < 1 else f"{fmt_bytes(bps)}/s"


def summarize_availability(pa: list[int], bins: int = 120) -> list[int]:
    if not pa:
        return []
    n = len(pa)
    if n <= bins:
        return [int(x) for x in pa]
    out = []
    for k in range(bins):
        lo = (k * n) // bins
        hi = max(lo + 1, ((k + 1) * n) // bins)
        out.append(int(min(pa[lo:hi])))
    return out


def capture_frame(
    machine: str,
    torrent: dict,
    peers_map: dict[str, dict],
    availability: list[int] | None = None,
    *,
    needed: int | None = None,
    pulled_bytes: int = 0,
    total_uploaded_bytes: int = 0,
    in_flight: int = 0,
    now: float | None = None,
) -> dict:
    ts = time.time() if now is None else float(now)
    rows = []
    live_waiters = 0
    cn_waiters = 0
    cn_v6_waiters = 0
    legit_up_bps = 0
    cn_up_bps = 0
    top_waiter_prog = 0.0
    for ep, p in peers_map.items():
        ip = policy.peer_ip(p)
        if not ip:
            continue
        legit = policy.legitimate(p)
        prog = float(p.get("progress", 0.0))
        tag = net_tag(p)
        up_spd = int(p.get("up_speed", 0) or 0)
        dl_spd = int(p.get("dl_speed", 0) or 0)
        if legit and 0.01 <= prog < 1.0:
            live_waiters += 1
            top_waiter_prog = max(top_waiter_prog, prog)
            legit_up_bps += up_spd
            if policy.domestic(p):
                cn_waiters += 1
                cn_up_bps += up_spd
                if ":" in ip:
                    cn_v6_waiters += 1
        rows.append(
            dict(
                ip_mask=mask_ip(ip),
                port=int(p.get("port", 0) or 0),
                tag=tag,
                flags=str(p.get("flags") or "").strip(),
                client=str(p.get("client") or "")[:28],
                progress=round(prog, 5),
                dl_speed=dl_spd,
                up_speed=up_spd,
                downloaded=int(p.get("downloaded", 0) or 0),
                uploaded=int(p.get("uploaded", 0) or 0),
                relevance=round(float(p.get("relevance", 0.0) or 0.0), 4),
                legit=legit,
                domestic=policy.domestic(p),
            )
        )
    rows.sort(key=lambda r: (-r["progress"], not r["domestic"], -r["up_speed"], r["ip_mask"]))
    pa = availability or []
    zero_pieces = sum(1 for v in pa if v == 0) if pa else None
    min_pa = min(pa) if pa else None
    return dict(
        ts=round(ts, 1),
        iso=datetime.datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S"),
        machine=config.name(machine),
        state=str(torrent.get("state") or "?"),
        our_progress=round(float(torrent.get("progress", 0.0) or 0.0), 5),
        seeds=int(torrent.get("num_seeds", 0) or 0),
        num_complete=int(torrent.get("num_complete", 0) or 0),
        dl_speed=int(torrent.get("dlspeed", 0) or 0),
        up_speed=int(torrent.get("upspeed", 0) or 0),
        legit_up_bps=legit_up_bps,
        cn_up_bps=cn_up_bps,
        live_waiters=live_waiters,
        cn_waiters=cn_waiters,
        cn_v6_waiters=cn_v6_waiters,
        top_waiter_prog=round(top_waiter_prog, 5),
        needed=needed,
        zero_pieces=zero_pieces,
        min_pa=min_pa,
        pulled_mib=round(pulled_bytes / policy.MIB, 2),
        uploaded_mib=round(total_uploaded_bytes / policy.MIB, 2),
        in_flight=in_flight,
        avail_bins=summarize_availability(pa),
        peers=rows[:20],
    )


def _load_font(size: int) -> ImageFont.FreeTypeFont | ImageFont.ImageFont:
    candidates = (
        "/usr/share/fonts/noto-cjk/NotoSansCJK-Regular.ttc",
        "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
        "/usr/share/fonts/wenquanyi/wqy-zenhei/wqy-zenhei.ttc",
    )
    for path in candidates:
        if os.path.exists(path):
            try:
                return ImageFont.truetype(path, size=size)
            except OSError:
                continue
    return ImageFont.load_default()


def render_snapshot_png(
    name: str,
    btih: str,
    stage_label: str,
    frame: dict,
    *,
    timeline: list[dict] | None = None,
    size_gib: float = 0.0,
    note: str = "",
    out_path: Path | None = None,
) -> bytes:
    """Render a crisp qBittorrent-style PNG snapshot (+ optional 10-frame zero-speed timeline)."""
    font_title = _load_font(16)
    font_hdr = _load_font(13)
    font_row = _load_font(13)
    font_small = _load_font(12)

    peers = frame.get("peers", [])[:16]
    tl = (timeline or [])[-10:]
    width = 1120
    row_h = 24
    header_h = 104
    table_h = 34 + max(1, len(peers)) * row_h + 10
    tl_h = (36 + len(tl) * 22 + 12) if tl else 0
    note_h = 32 if note else 0
    height = header_h + table_h + tl_h + note_h + 16

    img = Image.new("RGB", (width, height), (248, 250, 252))
    draw = ImageDraw.Draw(img)

    # Top banner
    draw.rectangle([0, 0, width, 66], fill=(28, 41, 56))
    draw.text((14, 10), f"[{stage_label}] {name}  ({btih[:12]}...)", fill=(255, 255, 255), font=font_title)
    summary = (
        f"机器: {frame.get('machine')} | 时间: {frame.get('iso')} | 大小: {size_gib:.2f} GiB | "
        f"做种: {frame.get('seeds')}({frame.get('num_complete')}) | 等待者: {frame.get('live_waiters')} "
        f"(国内 {frame.get('cn_waiters')} / v6 {frame.get('cn_v6_waiters')}) | "
        f"我方已拉: {frame.get('pulled_mib', 0):.1f} MiB | 累计上传: {frame.get('uploaded_mib', 0):.1f} MiB"
    )
    draw.text((14, 38), summary, fill=(203, 213, 225), font=font_small)

    # Availability Heatbar (like qBittorrent top bar)
    draw.text((14, 74), "分片可用性分布:", fill=(51, 65, 85), font=font_small)
    bar_x0, bar_y0, bar_w, bar_h = 122, 74, width - 138, 18
    draw.rectangle([bar_x0, bar_y0, bar_x0 + bar_w, bar_y0 + bar_h], fill=(226, 232, 240), outline=(148, 163, 184))
    bins = frame.get("avail_bins") or []
    if bins:
        step = bar_w / len(bins)
        for idx, val in enumerate(bins):
            if val <= 0:
                col = (220, 38, 38)      # Red: 0 copies!
            elif val == 1:
                col = (245, 158, 11)     # Amber: 1 copy
            elif val == 2:
                col = (56, 189, 248)     # Light blue: 2 copies
            else:
                col = (37, 99, 235)      # Deep blue: 3+ copies
            x1 = int(bar_x0 + idx * step)
            x2 = max(x1 + 1, int(bar_x0 + (idx + 1) * step))
            draw.rectangle([x1, bar_y0 + 1, min(bar_x0 + bar_w - 1, x2), bar_y0 + bar_h - 1], fill=col)
    else:
        draw.text((bar_x0 + 8, bar_y0 + 1), "(元数据/可用性采样中)", fill=(100, 116, 139), font=font_small)

    # Peer table header
    y = header_h
    cols = [
        (14, "地区/网络"),
        (110, "IP(打码)"),
        (295, "端口"),
        (355, "标志(Flags)"),
        (475, "客户端"),
        (665, "进度"),
        (740, "下载速度"),
        (840, "上传速度"),
        (940, "已下载"),
        (1030, "已上传"),
    ]
    draw.rectangle([10, y, width - 10, y + 28], fill=(226, 232, 240))
    for cx, title in cols:
        draw.text((cx, y + 6), title, fill=(15, 23, 42), font=font_hdr)
    y += 30

    if not peers:
        draw.text((20, y + 4), "（当前无已连接节点）", fill=(100, 116, 139), font=font_row)
        y += row_h
    else:
        for idx, p in enumerate(peers):
            bg = (255, 255, 255) if idx % 2 == 0 else (241, 245, 249)
            if not p.get("legit") or p.get("progress", 0) == 0:
                fg = (185, 28, 28)
            elif p.get("tag", "").startswith(("CN-EDU6", "CN-v6")):
                fg = (21, 128, 61)
            elif p.get("tag", "").startswith("CN-"):
                fg = (29, 78, 216)
            else:
                fg = (51, 65, 85)
            draw.rectangle([10, y, width - 10, y + row_h], fill=bg)
            vals = [
                p.get("tag", "?"),
                p.get("ip_mask", "?"),
                str(p.get("port", 0)),
                p.get("flags", "-") or "-",
                (p.get("client") or "(空)")[:22],
                f"{p.get('progress', 0) * 100:.2f}%",
                fmt_speed(p.get("dl_speed", 0)),
                fmt_speed(p.get("up_speed", 0)),
                fmt_bytes(p.get("downloaded", 0)),
                fmt_bytes(p.get("uploaded", 0)),
            ]
            for (cx, _), text in zip(cols, vals):
                draw.text((cx, y + 4), text, fill=fg, font=font_row)
            y += row_h

    # Optional 10-snapshot zero-speed timeline
    if tl:
        y += 10
        draw.rectangle([10, y, width - 10, y + 26], fill=(254, 243, 199))
        draw.text(
            (16, y + 5),
            f"连续 {len(tl)} 帧采样轨迹（用于判断是否可暂停 / 是否仍在等待缺片）",
            fill=(146, 64, 14),
            font=font_hdr,
        )
        y += 28
        for i, fr in enumerate(tl, 1):
            line = (
                f"#{i:02d} {fr.get('iso', '')[11:]} | 状态={fr.get('state')} | "
                f"做种={fr.get('seeds')} 等待={fr.get('live_waiters')}(国内{fr.get('cn_waiters')}/v6:{fr.get('cn_v6_waiters')}) | "
                f"领跑={fr.get('top_waiter_prog', 0)*100:.2f}% | 有效上传={fmt_speed(fr.get('legit_up_bps', 0))} "
                f"(国内={fmt_speed(fr.get('cn_up_bps', 0))}) | 缺片={fr.get('needed')} 在途={fr.get('in_flight')} | "
                f"已拉={fr.get('pulled_mib')}MiB 累传={fr.get('uploaded_mib')}MiB"
            )
            draw.text((16, y + 3), line, fill=(30, 41, 59), font=font_small)
            y += 22

    if note:
        y += 8
        draw.rectangle([10, y, width - 10, y + 28], fill=(239, 246, 255))
        draw.text((16, y + 6), note[:110], fill=(30, 64, 175), font=font_small)

    buf = io.BytesIO()
    img.save(buf, format="PNG", optimize=True)
    raw = buf.getvalue()
    if out_path is not None:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=out_path.parent, delete=False) as tmp:
            tmp.write(raw)
        os.replace(tmp.name, out_path)
    return raw


def format_frame_markdown(frame: dict, idx: int | None = None) -> str:
    prefix = f"### 帧 #{idx:02d} ({frame.get('iso')})" if idx is not None else f"### 快照 ({frame.get('iso')})"
    lines = [
        prefix,
        (
            f"- 机器: `{frame.get('machine')}` | 状态: `{frame.get('state')}` | "
            f"做种: {frame.get('seeds')}({frame.get('num_complete')}) | "
            f"有效等待者: {frame.get('live_waiters')} (国内 {frame.get('cn_waiters')} / v6 {frame.get('cn_v6_waiters')}) | "
            f"领跑进度: {frame.get('top_waiter_prog', 0)*100:.3f}% | "
            f"有效上传: {fmt_speed(frame.get('legit_up_bps', 0))} (国内 {fmt_speed(frame.get('cn_up_bps', 0))}) | "
            f"剩缺片: {frame.get('needed')} | 零拷贝片: {frame.get('zero_pieces')} | "
            f"在途拉取: {frame.get('in_flight')} | PikPak已拉: {frame.get('pulled_mib')} MiB | 累计上传: {frame.get('uploaded_mib')} MiB"
        ),
        "| 地区/网络 | IP段 | 端口 | 标志 | 客户端 | 进度 | 下载 | 上传 | 已下 | 已传 | 合法 |",
        "|---|---|---:|---|---|---:|---:|---:|---:|---:|---|",
    ]
    for p in frame.get("peers", [])[:14]:
        lines.append(
            f"| {p['tag']} | {p['ip_mask']} | {p['port']} | `{p['flags'] or '-'}` | "
            f"{p['client'] or '(空)'} | {p['progress']*100:.2f}% | {fmt_speed(p['dl_speed'])} | "
            f"{fmt_speed(p['up_speed'])} | {fmt_bytes(p['downloaded'])} | {fmt_bytes(p['uploaded'])} | "
            f"{'是' if p['legit'] else '否'} |"
        )
    return "\n".join(lines)


def load_deepseek_config() -> dict | None:
    cfg = config.AI
    key = os.environ.get("CLOUD2QB_AI_API_KEY", cfg.get("api_key"))
    if cfg.get("enabled") is not True or not key or not key.strip() or not cfg.get("base_url"):
        return None
    return dict(base_url=cfg["base_url"], api_key=key, model=cfg.get("model") or "deepseek-flash")


def call_deepseek_json(system_prompt: str, user_text: str, png_bytes: bytes | None = None, timeout: int = 35) -> dict:
    cfg = load_deepseek_config()
    if not cfg:
        return {"ok": False, "error": "missing_credentials"}
    content: object
    if png_bytes:
        b64 = base64.b64encode(png_bytes).decode("ascii")
        content = [
            {"type": "text", "text": user_text},
            {"type": "image_url", "image_url": {"url": f"data:image/png;base64,{b64}"}},
        ]
    else:
        content = user_text
    payload = {
        "model": cfg["model"],
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": content},
        ],
        "response_format": {"type": "json_object"},
        "max_tokens": 2048,
        "temperature": 0.1,
    }
    req = urllib.request.Request(
        cfg["base_url"].rstrip("/") + "/chat/completions",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Authorization": "Bearer " + cfg["api_key"],
            "Content-Type": "application/json",
        },
        method="POST",
    )
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return {"ok": False, "error": f"HTTP {exc.code}", "elapsed": round(time.monotonic() - t0, 2)}
    except Exception as exc:
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}", "elapsed": round(time.monotonic() - t0, 2)}
    msg = (raw.get("choices") or [{}])[0].get("message", {}).get("content", "")
    try:
        parsed = json.loads(msg)
    except Exception:
        return {"ok": False, "error": f"non-json: {msg[:160]}", "elapsed": round(time.monotonic() - t0, 2)}
    return {
        "ok": True,
        "data": parsed,
        "usage": raw.get("usage", {}),
        "elapsed": round(time.monotonic() - t0, 2),
        "model": cfg["model"],
    }


def log_ai_review(entry: dict) -> None:
    try:
        AI_REVIEWS_JSONL.parent.mkdir(parents=True, exist_ok=True)
        with AI_REVIEWS_JSONL.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except OSError:
        pass


def review_admit(name: str, btih: str, size_gib: float, frames: list[dict], save_png: bool = True) -> dict:
    """Ask deepseek-flash whether a candidate torrent is worth rescuing immediately."""
    latest = frames[-1]
    ts_tag = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    png_path = SNAPSHOT_DIR / f"{btih[:12]}_admit_{ts_tag}.png" if save_png else None
    png = render_snapshot_png(
        name, btih, "准入审核 ADMIT", latest, timeline=frames if len(frames) > 1 else None, size_gib=size_gib, out_path=png_path
    )
    system_prompt = (
        "你是 Anna's Archive（安娜的档案）Cloud2qB 网盘热补片救种总审核官。\n"
        "我们的目标是尽快把真正有真人志愿者在等的稀缺/卡死种子救活（喂到 100% 成为新做种者）。\n"
        "网盘额度很充裕，不要过度保守；只要明显值得救就果断放行！\n\n"
        + FLAGS_GLOSSARY
        + "\n\n准入判断原则：\n"
        "1. 强烈推荐开救（decision='rescue'）：\n"
        "   - 有国内/教育网 IPv6 或国内 IPv4 真人等待者（哪怕目前只有 1 个高进度 >=50% 或教育网 IPv6，或者 >=2 个国内/国际等待者含国内节点）；\n"
        "   - 多个节点整齐卡在某个共同进度（如都卡在 11.9%、85%、96%），说明缺共同分片，最适合网盘热补；\n"
        "   - 做种数少（0~2）或海外种源极慢（0 B/s / 几 KiB/s）。\n"
        "2. 建议跳过/不救（decision='skip'）：\n"
        "   - 全是 0.0% 挂机号、空客户端或 metaseeder/PCDN 灰产，没有真人下载者；\n"
        "   - 没有任何国内节点，且海外节点也完全 0 速僵死或刚起步 1%~15% 毫无互动；\n"
        "   - 已经有多个高速种子在满速给所有人传（外部自己几分钟就下完）。\n"
        "3. 可以再观察一下（decision='wait'）：刚开始探测样本还不够清楚。\n\n"
        "严格返回 JSON：{\"decision\": \"rescue\"|\"skip\"|\"wait\", \"priority\": \"high\"|\"normal\"|\"low\", \"reason\": \"30字以内中文理由\"}"
    )
    user_text = (
        f"请结合附带生成的 qBittorrent 风格节点截图和以下精确元数据，判断种子 `{name}` ({size_gib:.2f} GiB) 是否值得立即开救：\n\n"
        + "\n\n".join(format_frame_markdown(f, i) for i, f in enumerate(frames[-5:], 1))
    )
    res = call_deepseek_json(system_prompt, user_text, png)
    decision = "rescue"
    priority = "normal"
    reason = "API不可用·回退默认规则"
    if res.get("ok"):
        d = res["data"]
        cand = str(d.get("decision", "")).lower().strip()
        if cand in ("rescue", "skip", "wait"):
            decision = cand
        pr = str(d.get("priority", "")).lower().strip()
        if pr in ("high", "normal", "low"):
            priority = pr
        reason = str(d.get("reason") or "")[:120]
    out = dict(
        ok=res.get("ok", False),
        stage="admit",
        btih=btih,
        name=name,
        decision=decision,
        priority=priority,
        reason=reason,
        error=res.get("error"),
        elapsed=res.get("elapsed"),
        snapshot=str(png_path.relative_to(PIKPAK_DIR)) if png_path else None,
        ts=datetime.datetime.now().isoformat(timespec="seconds"),
    )
    log_ai_review(out)
    return out


def review_pause(
    name: str,
    btih: str,
    size_gib: float,
    frames: list[dict],
    volunteers_summary: list[dict],
    save_png: bool = True,
) -> dict:
    """Ask deepseek-flash after 10 consecutive 0-speed frames whether to pause/abandon or continue."""
    latest = frames[-1]
    ts_tag = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    png_path = SNAPSHOT_DIR / f"{btih[:12]}_pause10_{ts_tag}.png" if save_png else None
    png = render_snapshot_png(
        name,
        btih,
        f"连续{len(frames)}帧0速审核 PAUSE?",
        latest,
        timeline=frames[-10:],
        size_gib=size_gib,
        out_path=png_path,
    )
    system_prompt = (
        "你是 Anna's Archive Cloud2qB 救种的「连续10帧零速暂停审核官」。\n"
        "当一个正在救种的任务连续 10 个快照对有效下载者的上传速度几乎为 0 B/s 时，由你结合生成的截图和 10 帧时序数据，判断现在是否可以安全暂停/放弃，把名额腾给下一个种子。\n\n"
        + FLAGS_GLOSSARY
        + "\n\n审核判断标准（宁可少误杀，但绝不让真僵尸白占名额）：\n"
        "1. 判定继续救（decision='continue'）：\n"
        "   - 仍有国内/教育网节点在线且进度在 10 帧内有上涨，或我方刚热补入新分片/仍有大量缺片在途（in_flight>0）还没来得及分发；\n"
        "   - 有高进度（>=70%）国内节点刚连上处于 `d H X` / `H X` / `I H X`，且我们还没补完它缺的分片。\n"
        "2. 判定可以暂停释放名额（decision='pause'）：\n"
        "   - 连续 10 帧完全没有国内有效等待者，只剩海外低进度 `0 B/s` 节点（如 19.7% / 7.3% 不动）或全员 0% metaseeder 垃圾号；\n"
        "   - 或者我方已补入大量稀缺分片，但连续 10 帧所有等待者标志均为 `?` / `K` / 无请求、进度纹丝不动、上传恒为 0 B/s，彻底救不动；\n"
        "   - 或者原高进度目标已全部离场，只剩无关零速节点。\n"
        "3. 判定目标已完成可收尾（decision='graduate'）：\n"
        "   - 历史志愿者汇总显示原本卡住的 >=2 个高进度目标已经都被我们喂到 99.95%~100% 并完成做种。\n\n"
        "严格返回 JSON：{\"decision\": \"continue\"|\"pause\"|\"graduate\", \"confidence\": 0.0-1.0, \"reason\": \"40字以内中文理由\"}"
    )
    vol_lines = [
        "### 本轮历史志愿者累计统计（含已离线）：",
        "| IP段 | 国内 | 起始进度 | 最高进度 | 我方累计上传 | 客户端 |",
        "|---|---|---:|---:|---:|---|",
    ]
    for v in volunteers_summary[:12]:
        vol_lines.append(
            f"| {v['ip_mask']} | {'是' if v['domestic'] else '否'} | {v['first_prog']*100:.2f}% | "
            f"{v['max_prog']*100:.2f}% | {fmt_bytes(v['uploaded'])} | {v.get('client') or '-'} |"
        )
    # Compact 10-frame summary + full latest peer table to keep tokens lean & accurate
    tl_lines = [
        f"### 连续 {len(frames)} 帧零速轨迹汇总：",
        "| 帧 | 时间 | 状态 | 做种 | 等待(国内/v6) | 领跑进度 | 有效上传 | 国内上传 | 剩缺片 | 在途 | 已拉MiB | 累传MiB |",
        "|---:|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for idx, fr in enumerate(frames[-10:], 1):
        tl_lines.append(
            f"| #{idx:02d} | {fr['iso'][11:]} | `{fr['state']}` | {fr['seeds']} | "
            f"{fr['live_waiters']}({fr['cn_waiters']}/{fr['cn_v6_waiters']}) | {fr['top_waiter_prog']*100:.2f}% | "
            f"{fmt_speed(fr['legit_up_bps'])} | {fmt_speed(fr['cn_up_bps'])} | {fr['needed']} | "
            f"{fr['in_flight']} | {fr['pulled_mib']} | {fr['uploaded_mib']} |"
        )
    user_text = (
        f"请审阅种子 `{name}` ({size_gib:.2f} GiB) 的连续 {len(frames)} 帧零速快照截图与以下元数据，判断是否可以暂停：\n\n"
        + "\n".join(tl_lines)
        + "\n\n"
        + format_frame_markdown(latest)
        + "\n\n"
        + "\n".join(vol_lines)
    )
    res = call_deepseek_json(system_prompt, user_text, png)
    decision = "continue"
    confidence = 0.0
    reason = "API不可用·安全保底继续"
    if res.get("ok"):
        d = res["data"]
        cand = str(d.get("decision", "")).lower().strip()
        if cand in ("continue", "pause", "graduate"):
            decision = cand
        try:
            confidence = float(d.get("confidence", 0.5))
        except (TypeError, ValueError):
            confidence = 0.5
        reason = str(d.get("reason") or "")[:120]
    out = dict(
        ok=res.get("ok", False),
        stage="pause_10x0",
        btih=btih,
        name=name,
        decision=decision,
        confidence=confidence,
        reason=reason,
        error=res.get("error"),
        elapsed=res.get("elapsed"),
        snapshot=str(png_path.relative_to(PIKPAK_DIR)) if png_path else None,
        ts=datetime.datetime.now().isoformat(timespec="seconds"),
    )
    log_ai_review(out)
    return out


def save_stage_snapshot(a: dict, stage: str, stage_label: str, frame: dict, note: str = "") -> str:
    """Render and persist a permanent START or END snapshot PNG for the archive report."""
    run_tag = str(int(a.get("started_ts") or time.time()))
    fname = f"{a['btih'][:12]}_{run_tag}_{stage}.png"
    out_path = SNAPSHOT_DIR / fname
    render_snapshot_png(
        a.get("name", a["btih"][:10]),
        a["btih"],
        stage_label,
        frame,
        size_gib=a.get("torrent_size_bytes", 0) / policy.GIB,
        note=note,
        out_path=out_path,
    )
    return str(out_path.relative_to(PIKPAK_DIR))


def _load_archive_rows() -> list[dict]:
    if not ARCHIVE_JSONL.exists():
        return []
    out = []
    for ln in ARCHIVE_JSONL.read_text(encoding="utf-8").splitlines():
        if ln.strip():
            try:
                out.append(json.loads(ln))
            except Exception:
                continue
    return out


def upsert_archive_record(record: dict) -> None:
    """Persist one torrent run's Before/Review/After record and regenerate RESCUE_ARCHIVE_REPORT.md."""
    rows = _load_archive_rows()
    run_id = record["run_id"]
    updated = []
    replaced = False
    for r in rows:
        if r.get("run_id") == run_id:
            merged = {**r, **record}
            # Preserve earlier start snapshot & ai_reviews if not overwritten
            if not record.get("start_snapshot") and r.get("start_snapshot"):
                merged["start_snapshot"] = r["start_snapshot"]
            if not record.get("start_frame") and r.get("start_frame"):
                merged["start_frame"] = r["start_frame"]
            updated.append(merged)
            replaced = True
        else:
            updated.append(r)
    if not replaced:
        updated.append(record)
    ARCHIVE_JSONL.parent.mkdir(parents=True, exist_ok=True)
    tmp_j = ARCHIVE_JSONL.with_suffix(".jsonl.tmp")
    tmp_j.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in updated), encoding="utf-8")
    os.replace(tmp_j, ARCHIVE_JSONL)
    render_archive_markdown(updated)


def render_archive_markdown(rows: list[dict]) -> None:
    graduated = [r for r in rows if r.get("end_reason") == "毕业"]
    total_pulled = sum(float(r.get("pikpak_pulled_gib", 0) or 0) for r in rows)
    total_uploaded = sum(float(r.get("uploaded_gib", 0) or 0) for r in rows)
    total_freed = sum(float(r.get("freed_gib", 0) or 0) for r in rows)

    lines = [
        "# 安娜的档案 · Cloud2qB 救种全过程工作留痕档案（含开始/AI审核/结束快照）",
        "",
        f"> 最后更新：`{datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}` | "
        f"归档任务数：**{len(rows)}**（已毕业：**{len(graduated)}**） | "
        f"累计网盘补片：**{total_pulled:.3f} GiB** | "
        f"累计对外上传：**{total_uploaded:.3f} GiB** | "
        f"累计释放磁盘：**{total_freed:.3f} GiB**",
        "",
        "本档案在种子从 qBittorrent 删除**之前**自动固化**开始快照、DeepSeek Flash 审核快照与结束快照**，以及所有参与志愿者的前后进度与上传明细，清理磁盘后依然永久可查。",
        "",
        "<details>",
        "<summary>📖 qBittorrent / libtorrent 对端标志位（Flags）含义速查表</summary>",
        "",
        "| 标志 | 含义 | 救种判读 |",
        "|---|---|---|",
        "| `D` | 正在从对方下载（我感兴趣 & 对方解阻） | 正常从种源/同行拉取 |",
        "| `d` | 我想下但对方阻塞了我（choked） | 对方没给我传；高进度国内节点出现 `d H X` 通常是在等缺片 |",
        "| `U` | 我正在向对方上传（对方感兴趣 & 我解阻） | 正在有效救种供片 |",
        "| `u` | 对方想向我下，但我暂时阻塞了对方 | 对方需要我们的分片，等待上传槽位 |",
        "| `K` | 对方解阻了我，但我对对方没兴趣 | 对方没有我需要的片 |",
        "| `?` | 我解阻了对方，但对方对我没兴趣 | 我目前没有对方缺的片（若已补片仍长期 `?` 说明对方不缺或卡住） |",
        "| `O` | 乐观解阻塞（Optimistic Unchoke） | 常规轮询试探 |",
        "| `S` | Snubbed（长时间未响应块请求） | 对方速度极慢或假死 |",
        "| `I` | 入站连接 | 对方主动连入，网络双向通畅 |",
        "| `H` / `X` / `L` | DHT / PeX / 本地发现 | 节点来源（不依赖海外 UDP Tracker） |",
        "| `E` / `e` | 全程加密 / 握手加密 | 防运营商限流，属正常客户端特征 |",
        "| `P` | uTP（UDP 传输） | 常见于家用宽带 NAT 穿透 |",
        "",
        "</details>",
        "",
        "---",
        "",
    ]

    for r in reversed(rows):
        status = r.get("end_reason", "进行中")
        badge = "✅ 毕业" if status == "毕业" else ("🚀 进行中" if status == "进行中" else f"⏹ {status}")
        lines.append(f"## {badge} · `{r.get('name')}` (`{r.get('btih', '')[:12]}`)")
        lines.append("")
        lines.append(
            f"- **机器**：`{r.get('machines')}` | **大小**：`{r.get('torrent_size_gib', 0):.3f} GiB` | "
            f"**时间**：`{r.get('started_at')}` → `{r.get('ended_at') or '进行中'}`"
        )
        lines.append(
            f"- **流量账单**：PikPak 补片 **`{r.get('pikpak_pulled_gib', 0):.3f} GiB`** | "
            f"对外累计上传 **`{r.get('uploaded_gib', 0):.3f} GiB`** | "
            f"释放空间：`{config.name('local')} {r.get('freed_local_gib', 0):.3f} GiB` / `{config.name('remote')} {r.get('freed_remote_gib', 0):.3f} GiB`"
        )
        if r.get("start_situation"):
            lines.append(f"- **开始状态**：{r['start_situation']}（做种数：{r.get('start_seed_count', '-')}）")
        if r.get("attributed_peers"):
            lines.append(f"- **归因喂满 100% 节点（{len(r['attributed_peers'])} 个）**：" + "；".join(r["attributed_peers"]))
        lines.append("")

        if r.get("start_snapshot"):
            lines.append("### 1. 开始时快照（Before）")
            lines.append(f"![开始快照]({r['start_snapshot']})")
            lines.append("")
        if r.get("start_frame") and r["start_frame"].get("peers"):
            lines.append("| 地区/网络 | IP段 | 标志 | 客户端 | 开始进度 | 开始上传 |")
            lines.append("|---|---|---|---|---:|---:|")
            for p in r["start_frame"]["peers"][:10]:
                lines.append(
                    f"| {p['tag']} | `{p['ip_mask']}` | `{p['flags'] or '-'}` | {p['client'] or '(空)'} | "
                    f"{p['progress']*100:.2f}% | {fmt_bytes(p['uploaded'])} |"
                )
            lines.append("")

        reviews = r.get("ai_reviews") or []
        if reviews:
            lines.append("### 2. DeepSeek Flash 审核记录")
            for rev in reviews:
                lines.append(
                    f"- `{rev.get('ts')}` [`{rev.get('stage')}`] → **`{rev.get('decision')}`**：{rev.get('reason')} "
                    f"(耗时 {rev.get('elapsed')}s)"
                )
                if rev.get("snapshot"):
                    lines.append(f"  ![AI审核快照]({rev['snapshot']})")
            lines.append("")

        if r.get("end_snapshot"):
            lines.append("### 3. 结束时快照（After · 清理前固化）")
            lines.append(f"![结束快照]({r['end_snapshot']})")
            lines.append("")

        vols = r.get("volunteers_final") or []
        if vols:
            lines.append("### 4. 参与节点前后对比与贡献明细")
            lines.append("| IP段 | 国内 | 客户端 | 起始进度 | 最高进度 | 我方累计上传 | 归因 100% |")
            lines.append("|---|---|---|---:|---:|---:|---|")
            for v in vols[:15]:
                lines.append(
                    f"| `{v['ip_mask']}` | {'是' if v.get('domestic') else '否'} | {v.get('client') or '-'} | "
                    f"{v['first_prog']*100:.2f}% | {v['max_prog']*100:.2f}% | {fmt_bytes(v['uploaded'])} | "
                    f"{'✅ 是' if v.get('graduated') else '—'} |"
                )
            lines.append("")
        lines.append("---")
        lines.append("")

    tmp_m = ARCHIVE_MD.with_suffix(".md.tmp")
    tmp_m.write_text("\n".join(lines), encoding="utf-8")
    os.replace(tmp_m, ARCHIVE_MD)
