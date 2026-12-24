#!/usr/bin/env python3
"""Floating dual-cloud HUD with separate physical, useful and estimated rates."""

from __future__ import annotations

import json
import signal
import sys
import threading
import time
from datetime import datetime
from pathlib import Path

from PySide6.QtCore import QPoint, QRectF, Qt, QTimer
from PySide6.QtGui import QAction, QColor, QFont, QPainter, QPainterPath, QPen
from PySide6.QtWidgets import (
    QApplication,
    QHBoxLayout,
    QLabel,
    QMenu,
    QPushButton,
    QVBoxLayout,
    QWidget,
)

import cloud2qb_config as config
import relay_flow as flow
from relay_metrics import compute_task_metrics, aggregate, historical_hits, log_rates

PIKPAK_DIR = config.STATE_DIR
LOG_PATH = PIKPAK_DIR / "auto_relay.log"
STATE_PATH = PIKPAK_DIR / "relay_state.json"
LEDGER_PATH = PIKPAK_DIR / "rescue_ledger.md"

RAPID_STATE_PATH = PIKPAK_DIR / "baidu_rapid_auto_state.jsonl"
_MIB = 1024**2


def fmt_rate(bps: float) -> str:
    if bps >= 1048576:
        return f"{bps / 1048576:.2f}M"
    if bps >= 1024:
        return f"{bps / 1024:.0f}K"
    return f"{bps:.0f}B"


def fmt_gb(num_bytes: float) -> str:
    if num_bytes >= 1e9:
        return f"{num_bytes / 1e9:.2f}G"
    if num_bytes >= 1e6:
        return f"{num_bytes / 1e6:.0f}M"
    return f"{num_bytes / 1e3:.0f}K"


def read_tail_lines(path: Path, max_bytes: int = 524288) -> list[str]:
    try:
        size = path.stat().st_size
        with path.open("rb") as f:
            if size > max_bytes:
                f.seek(size - max_bytes)
                f.readline()
            return f.read().decode("utf-8", errors="ignore").splitlines()
    except OSError:
        return []


class LivePoller:
    """Background 1.5s poller: direct qBittorrent API for instant upload speeds + log tail for PikPak supply."""

    def __init__(self):
        self._lock = threading.Lock()
        self._latest: dict = {
            "alive": False,
            "prod_bps": 0.0,
            "net_up_bps": 0.0,
            "up_bps": 0.0,
            "workers": "-/-",
            "today_gb": 0.0,
            "grad_today": 0,
            "tasks": [],
            "ts_str": "--:--:--",
        }
        self._local = None
        self._remote = None
        self._last_conn_try = 0.0
        self._hits_at = 0.0
        self._hits = {}
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True, name="hud-poller")
        self._thread.start()

    def stop(self):
        self._stop.set()

    def snapshot(self) -> dict:
        with self._lock:
            return dict(self._latest)

    def _ensure_qb(self):
        now = time.time()
        if (self._local and (self._remote or not config.REMOTE_ENABLED)) or now - self._last_conn_try < 15:
            return
        self._last_conn_try = now
        try:
            import pikpak_auto_relay as par

            if self._local is None:
                try:
                    self._local = par.connect_local()
                except Exception:
                    self._local = None
            if config.REMOTE_ENABLED and self._remote is None:
                try:
                    self._remote = par.try_connect_remote()
                except Exception:
                    self._remote = None
        except Exception:
            pass

    def _live_qb_speeds(self) -> dict[tuple[str, str], dict]:
        """Returns {(host_label, btih): {upspeed, dlspeed, num_leechs}} directly from qB WebUI."""
        out: dict[tuple[str, str], dict] = {}
        for label, cli_attr in (("local", "_local"), ("remote", "_remote")):
            cli = getattr(self, cli_attr)
            if not cli:
                continue
            try:
                ts = cli.torrents()
                for h, info in ts.items():
                    out[(label, h)] = {
                        "upspeed": float(info.get("upspeed", 0) or 0),
                        "dlspeed": float(info.get("dlspeed", 0) or 0),
                        "num_leechs": int(info.get("num_leechs", 0) or 0),
                    }
            except Exception:
                setattr(self, cli_attr, None)
        return out

    def _collect_once(self) -> dict:
        now = time.time()
        today = datetime.now().strftime("%Y-%m-%d")
        self._ensure_qb()
        live_qb = self._live_qb_speeds()

        rates = log_rates(read_tail_lines(LOG_PATH), now)
        latest_top = rates.pop("latest_top")
        if now - self._hits_at >= 10:
            self._hits = historical_hits(RAPID_STATE_PATH)
            self._hits_at = now

        # 2) Combine relay_state.json metadata with instant 1.5s live qBittorrent upload speeds
        up_bps = 0.0
        net_up_bps = 0.0
        today_gb = bd_today = 0.0
        tasks: list[dict] = []
        try:
            state = json.loads(STATE_PATH.read_text(encoding="utf-8"))
            daily = state.get("daily_pikpak_pulled_bytes", {})
            today_gb = daily.get(today, 0) / 1e9
            bd_today = state.get('daily_baidu_pulled_bytes', {}).get(today, 0) / 1e9
            for h, a in state.get("active", {}).items():
                machines = a.get("machines") or []
                live_up = 0.0
                got_live = False
                for m in machines:
                    if (m, h) in live_qb:
                        live_up += live_qb[(m, h)]["upspeed"]
                        got_live = True
                # Use real-time qB upload speed when available; fallback to relay_state domestic_speed
                task_up = live_up if got_live else float(a.get("domestic_speed", 0) or 0)
                up_bps += task_up

                live_cn = int(a.get("live_cn", 0) or 0)
                live_real = int(a.get("live_real", 0) or 0)
                flows = a.get("flows", {}) or {}
                flow_leaders = max(
                    (int(fl.get("leaders", 0) or 0) for fl in flows.values()),
                    default=0,
                )
                fanout = max(1, live_cn if live_cn > 0 else (flow_leaders or live_real))
                task_net = task_up / fanout
                net_up_bps += task_net

                prog = latest_top.get(
                    h[:10],
                    flow.top_waiter_progress(a) * 100.0,
                )
                host = "+".join(map(config.name, machines)) or "?"
                cloud = "BD" if a.get("cloud_source") == "baidu_webdav" else (
                    "PP+BD" if a.get("bd_remote_dir") and a.get("books") else "PP"
                )
                tasks.append(
                    {
                        **compute_task_metrics(a, flow.torrent_debt_limit(flows.values())),
                        "btih": h,
                        "host": host,
                        "cloud": cloud,
                        "name": str(a.get("name", h[:10])).removesuffix(".torrent"),
                        "prog": min(100.0, max(0.0, prog)),
                        "up_bps": task_up,
                        "net_bps": task_net,
                        "fanout": fanout,
                        "cn": live_cn,
                        "grad": int(a.get("graduated_count", 0) or 0),
                    }
                )
            tasks.sort(key=lambda t: (t["prog"] < 95, -t["up_bps"], -t["prog"]))
        except Exception:
            pass

        grad_today = 0
        try:
            for line in LEDGER_PATH.read_text(encoding="utf-8", errors="ignore").splitlines():
                if line.startswith(f"| {today}") and "| 毕业 |" in line:
                    grad_today += 1
        except OSError:
            pass

        return {
            **rates,
            **aggregate(tasks),
            "rapid": self._hits,
            "bd_today": bd_today,
            "net_up_bps": net_up_bps,
            "up_bps": up_bps,
            "today_gb": today_gb,
            "grad_today": grad_today,
            "tasks": tasks,
            "ts_str": datetime.now().strftime("%H:%M:%S"),
        }

    def _loop(self):
        while not self._stop.is_set():
            try:
                data = self._collect_once()
                with self._lock:
                    self._latest = data
            except Exception:
                pass
            self._stop.wait(1.5)


class SparkBar(QWidget):
    """Slim 20px sparkline: PP (cyan), BD (violet), dedup net (gold), physical up (green)."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setFixedHeight(20)
        self.pp_hist: list[float] = [0.0] * 36
        self.bd_hist: list[float] = [0.0] * 36
        self.net_hist: list[float] = [0.0] * 36
        self.up_hist: list[float] = [0.0] * 36

    def push(self, pp_bps: float, bd_bps: float, net_bps: float, up_bps: float):
        self.pp_hist = (self.pp_hist + [pp_bps])[-36:]
        self.bd_hist = (self.bd_hist + [bd_bps])[-36:]
        self.net_hist = (self.net_hist + [net_bps])[-36:]
        self.up_hist = (self.up_hist + [up_bps])[-36:]
        self.update()

    def paintEvent(self, _event):
        p = QPainter(self)
        p.setRenderHint(QPainter.Antialiasing)
        w, h = self.width(), self.height()
        peak = max(
            1048576.0,
            max(self.pp_hist),
            max(self.bd_hist),
            max(self.net_hist),
            max(self.up_hist),
        )
        step = w / max(1, len(self.pp_hist) - 1)

        def draw_line(vals: list[float], color: QColor, width: float = 1.4):
            path = QPainterPath()
            for idx, v in enumerate(vals):
                x = idx * step
                y = h - 2 - (v / peak) * (h - 4)
                if idx == 0:
                    path.moveTo(x, y)
                else:
                    path.lineTo(x, y)
            p.setPen(QPen(color, width))
            p.drawPath(path)

        draw_line(self.up_hist, QColor("#34d399"), 1.5)
        draw_line(self.net_hist, QColor("#fbbf24"), 1.4)
        draw_line(self.pp_hist, QColor("#38bdf8"), 1.4)
        if any(self.bd_hist):
            draw_line(self.bd_hist, QColor("#a78bfa"), 1.4)


class TaskProgressBar(QWidget):
    """Compact inline 46x4 muted slate/soft-green progress bar next to percentage."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setFixedSize(46, 4)
        self._prog = 0.0

    def set_progress(self, pct: float):
        clamped = max(0.0, min(100.0, float(pct)))
        if abs(clamped - self._prog) > 0.01:
            self._prog = clamped
            self.update()

    def paintEvent(self, _event):
        p = QPainter(self)
        p.setRenderHint(QPainter.Antialiasing)
        w = float(self.width())
        h = float(self.height())
        p.setPen(Qt.NoPen)
        p.setBrush(QColor(148, 163, 184, 52))
        p.drawRoundedRect(QRectF(0.0, 0.0, w, h), 2.0, 2.0)

        frac = self._prog / 100.0
        if frac > 0.002:
            fill_w = max(3.0, min(w, w * frac))
            color = (
                QColor(52, 211, 153, 225)
                if self._prog >= 95.0
                else QColor(110, 231, 183, 155)
            )
            p.setBrush(color)
            p.drawRoundedRect(QRectF(0.0, 0.0, fill_w, h), 2.0, 2.0)


class TaskRowWidget(QWidget):
    """Single-line compact monospace row with an inline 46px progress bar."""

    def __init__(self, parent=None):
        super().__init__(parent)
        lay = QHBoxLayout(self)
        lay.setContentsMargins(0, 1, 0, 1)
        lay.setSpacing(5)

        self.lbl_left = QLabel("")
        self.lbl_left.setTextFormat(Qt.PlainText)
        self.lbl_left.setFont(QFont("JetBrains Mono", 8))
        self.lbl_left.setStyleSheet("color: #e2e8f0;")
        lay.addWidget(self.lbl_left)

        self.bar = TaskProgressBar(self)
        lay.addWidget(self.bar, 0, Qt.AlignVCenter)

        self.lbl_right = QLabel("")
        self.lbl_right.setFont(QFont("JetBrains Mono", 8))
        self.lbl_right.setStyleSheet("color: #cbd5e1;")
        lay.addWidget(self.lbl_right)
        lay.addStretch()

    def update_data(self, t: dict):
        tag = f"[{t['cloud']}] "
        name = f"{tag}{t['name']}"
        self.lbl_left.setText(f"[{t['host']:<4s}] {name:<11s}")

        star = f" ★{t['grad']}" if t["grad"] else ""
        cn = f"({t['cn']}国)" if t["cn"] else ""
        eff = t["useful_ratio"] * 100.0
        self.lbl_right.setText(
            f"{t['prog']:5.1f}% 用{eff:3.0f}% {t['leverage']:.1f}x "
            f"净{fmt_rate(t['net_bps']):>5s}/总{fmt_rate(t['up_bps']):>5s}{cn}{star}"
        )
        red_str = fmt_gb(t["redundant_bytes"])
        debt_mib = t["debt"] / _MIB
        cap_mib = t["debt_cap"] / _MIB
        self.setToolTip(
            f"任务：{t['name']} ({t['host']} · {t['cloud']})\n"
            f"有用率: {eff:.1f}% (冗余 {red_str}) · 杠杆: {t['leverage']:.2f}x\n"
            f"债务: {debt_mib:.0f}/{cap_mib:.0f} MiB · 缺片: {t['needed']} · 挂载书: {t['books']}"
        )
        self.bar.set_progress(t["prog"])


class RelayHUD(QWidget):
    def __init__(self):
        super().__init__()
        self._drag_pos: QPoint | None = None
        self._expanded = False
        self._pinned = True
        self._row_widgets: dict[str, TaskRowWidget] = {}
        self.poller = LivePoller()

        self.setWindowTitle("Cloud2qB")
        self.setAttribute(Qt.WA_TranslucentBackground, True)
        self._apply_flags()

        root = QVBoxLayout(self)
        root.setContentsMargins(10, 8, 10, 8)
        root.setSpacing(4)

        top = QHBoxLayout()
        top.setSpacing(6)

        self.dot = QLabel("●")
        self.dot.setStyleSheet("color: #34d399; font-size: 11px;")
        top.addWidget(self.dot)

        self.lbl_down = QLabel("↓PP 0K BD 0K")
        self.lbl_down.setToolTip("原始网盘拉取速率：PikPak(15-30s) / 百度(3分钟整书均速)")
        self.lbl_down.setFont(QFont("JetBrains Mono", 9, QFont.Bold))
        self.lbl_down.setStyleSheet("color: #38bdf8;")
        top.addWidget(self.lbl_down)

        self.lbl_useful = QLabel("✓实 0K")
        self.lbl_useful.setToolTip("实际交付速率：PP 15/30s、BD 180s（扣除整书冗余与失败重试）")
        self.lbl_useful.setFont(QFont("JetBrains Mono", 9, QFont.Bold))
        self.lbl_useful.setStyleSheet("color: #2dd4bf;")
        top.addWidget(self.lbl_useful)

        self.lbl_net = QLabel("◈净 0K")
        self.lbl_net.setToolTip("估算去重净上传（实时总传÷并发接收人数）")
        self.lbl_net.setFont(QFont("JetBrains Mono", 9, QFont.Bold))
        self.lbl_net.setStyleSheet("color: #fbbf24;")
        top.addWidget(self.lbl_net)

        self.lbl_up = QLabel("↑总 0K")
        self.lbl_up.setToolTip("受管 qBittorrent 实时物理上传总速率（1.5s直连刷新）")
        self.lbl_up.setFont(QFont("JetBrains Mono", 9, QFont.Bold))
        self.lbl_up.setStyleSheet("color: #34d399;")
        top.addWidget(self.lbl_up)

        top.addStretch()

        self.btn_toggle = QPushButton("▾")
        self.btn_toggle.setFixedSize(18, 18)
        self.btn_toggle.setCursor(Qt.PointingHandCursor)
        self.btn_toggle.setStyleSheet(
            "QPushButton{color:#94a3b8;background:transparent;border:none;font-size:12px;}"
            "QPushButton:hover{color:#f8fafc;}"
        )
        self.btn_toggle.clicked.connect(self.toggle_expand)
        top.addWidget(self.btn_toggle)

        self.btn_close = QPushButton("×")
        self.btn_close.setFixedSize(18, 18)
        self.btn_close.setCursor(Qt.PointingHandCursor)
        self.btn_close.setStyleSheet(
            "QPushButton{color:#64748b;background:transparent;border:none;font-size:13px;}"
            "QPushButton:hover{color:#f87171;}"
        )
        self.btn_close.clicked.connect(self.close)
        top.addWidget(self.btn_close)

        root.addLayout(top)

        self.lbl_meta = QLabel("有用 --% · 杠杆 -x · 并发 -/- · --:--:--")
        self.lbl_meta.setFont(QFont("Noto Sans CJK SC", 8))
        self.lbl_meta.setStyleSheet("color: #cbd5e1;")
        root.addWidget(self.lbl_meta)

        self.spark = SparkBar(self)
        root.addWidget(self.spark)

        # Collapsible structured drawer
        self.drawer = QWidget(self)
        dlay = QVBoxLayout(self.drawer)
        dlay.setContentsMargins(0, 4, 0, 0)
        dlay.setSpacing(4)

        self.lbl_summary = QLabel("")
        self.lbl_summary.setFont(QFont("Noto Sans CJK SC", 7))
        self.lbl_summary.setStyleSheet(
            "color: #cbd5e1; border-top: 1px solid rgba(148,163,184,0.22); padding-top: 4px;"
        )
        dlay.addWidget(self.lbl_summary)

        self.rows_box = QVBoxLayout()
        self.rows_box.setContentsMargins(0, 0, 0, 0)
        self.rows_box.setSpacing(2)
        dlay.addLayout(self.rows_box)

        self.lbl_empty = QLabel("暂无活跃任务")
        self.lbl_empty.setFont(QFont("Noto Sans CJK SC", 8))
        self.lbl_empty.setStyleSheet("color: #94a3b8;")
        self.lbl_empty.setVisible(False)
        dlay.addWidget(self.lbl_empty)

        self.drawer.setVisible(False)
        root.addWidget(self.drawer)

        self.setMinimumWidth(335)
        self.adjustSize()
        self._move_to_corner()

        self.timer = QTimer(self)
        self.timer.timeout.connect(self.refresh)
        self.timer.start(1500)
        self.refresh()

    def closeEvent(self, event):
        self.poller.stop()
        super().closeEvent(event)

    def _apply_flags(self):
        flags = Qt.FramelessWindowHint | Qt.Tool
        if self._pinned:
            flags |= Qt.WindowStaysOnTopHint
        self.setWindowFlags(flags)

    def _move_to_corner(self):
        screen = QApplication.primaryScreen()
        if screen:
            geo = screen.availableGeometry()
            self.move(geo.right() - self.width() - 24, geo.top() + 56)

    def toggle_expand(self):
        self._expanded = not self._expanded
        self.drawer.setVisible(self._expanded)
        self.btn_toggle.setText("▴" if self._expanded else "▾")
        self.setMinimumWidth(335)
        self.adjustSize()

    def _sync_rows(self, tasks: list[dict]):
        active_ids = {t["btih"] for t in tasks}
        for h in list(self._row_widgets):
            if h not in active_ids:
                w = self._row_widgets.pop(h)
                self.rows_box.removeWidget(w)
                w.deleteLater()
        self.lbl_empty.setVisible(not tasks)
        for idx, t in enumerate(tasks):
            h = t["btih"]
            w = self._row_widgets.get(h)
            if w is None:
                w = TaskRowWidget(self.drawer)
                self._row_widgets[h] = w
            w.update_data(t)
            if self.rows_box.indexOf(w) != idx:
                self.rows_box.insertWidget(idx, w)

    def refresh(self):
        m = self.poller.snapshot()
        self.dot.setStyleSheet(
            f"color: {'#34d399' if m['alive'] else '#f87171'}; font-size: 11px;"
        )
        self.lbl_down.setText(
            f"↓PP {fmt_rate(m['prod_bps'])} BD {fmt_rate(m.get('bd_bps', 0))}"
        )
        self.lbl_useful.setText(f"✓实 {fmt_rate(m.get('useful_bps', 0))}")
        self.lbl_net.setText(f"◈净 {fmt_rate(m['net_up_bps'])}")
        self.lbl_up.setText(f"↑总 {fmt_rate(m['up_bps'])}")

        eff_pct = m.get("active_useful_ratio", 0.0) * 100.0
        lev = m.get("avg_leverage", 0.0)
        self.lbl_meta.setText(
            f"有用 {eff_pct:.1f}% · 杠杆 {lev:.1f}x · 并发 {m['workers']} · "
            f"PP {m['today_gb']:.1f}G BD {m.get('bd_today', 0):.1f}G · 毕业 {m['grad_today']} · {m['ts_str']}"
        )
        self.lbl_meta.setToolTip(
            f"在途任务累计冗余: {m.get('active_redundant_gb', 0):.2f} GB\n"
            "有用率 = 已验证交付片字节 ÷ (PikPak+百度+不确定拉取总字节)\n"
            "杠杆 = 剔除作弊后的去重累计上传 ÷ 总拉取字节"
        )
        self.spark.push(
            m["prod_bps"], m.get("bd_bps", 0.0), m["net_up_bps"], m["up_bps"]
        )

        rapid = m.get("rapid") or {}
        rh, rm = int(rapid.get("hits", 0)), int(rapid.get("misses", 0))
        rtot = rh + rm
        rpct = (rh / rtot * 100.0) if rtot else 0.0
        r_str = (
            f"历史命中 {rh}/{rtot} ({rpct:.1f}%, {fmt_gb(rapid.get('hit_bytes', 0))})"
            if rtot
            else "历史命中 暂无记录"
        )
        self.lbl_summary.setText(
            f"在途冗余 {m.get('active_redundant_gb', 0):.2f}G · {r_str}"
        )
        self._sync_rows(m["tasks"])

        if self._expanded:
            self.adjustSize()

    def paintEvent(self, _event):
        p = QPainter(self)
        p.setRenderHint(QPainter.Antialiasing)
        rect = self.rect().adjusted(1, 1, -1, -1)
        path = QPainterPath()
        path.addRoundedRect(rect, 11, 11)
        p.fillPath(path, QColor(15, 23, 42, 226))
        p.setPen(QPen(QColor(148, 163, 184, 72), 1.0))
        p.drawPath(path)

    def mousePressEvent(self, event):
        if event.button() == Qt.LeftButton:
            self._drag_pos = event.globalPosition().toPoint() - self.frameGeometry().topLeft()
            event.accept()

    def mouseMoveEvent(self, event):
        if self._drag_pos is not None and event.buttons() & Qt.LeftButton:
            self.move(event.globalPosition().toPoint() - self._drag_pos)
            event.accept()

    def mouseReleaseEvent(self, _event):
        self._drag_pos = None

    def mouseDoubleClickEvent(self, _event):
        self.toggle_expand()

    def contextMenuEvent(self, event):
        menu = QMenu(self)
        act_exp = QAction("收起详情" if self._expanded else "展开任务列表", self)
        act_exp.triggered.connect(self.toggle_expand)
        menu.addAction(act_exp)

        act_pin = QAction("取消置顶" if self._pinned else "窗口置顶", self)

        def _toggle_pin():
            self._pinned = not self._pinned
            pos = self.pos()
            self._apply_flags()
            self.move(pos)
            self.show()

        act_pin.triggered.connect(_toggle_pin)
        menu.addAction(act_pin)

        act_quit = QAction("关闭悬浮窗", self)
        act_quit.triggered.connect(self.close)
        menu.addAction(act_quit)
        menu.exec(event.globalPos())


def main():
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    app = QApplication(sys.argv)
    hud = RelayHUD()
    hud.show()
    sys.exit(app.exec())


if __name__ == "__main__":
    main()
