#!/usr/bin/env python3
"""Minimal Thunder-style real-time 3-metric floating speed HUD for PikPak Auto Relay."""

from __future__ import annotations

import json
import re
import signal
import sys
import threading
import time
from datetime import datetime
from pathlib import Path

from PySide6.QtCore import QPoint, Qt, QTimer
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

PIKPAK_DIR = config.STATE_DIR
LOG_PATH = PIKPAK_DIR / "auto_relay.log"
STATE_PATH = PIKPAK_DIR / "relay_state.json"
LEDGER_PATH = PIKPAK_DIR / "rescue_ledger.md"

_TS_RE = re.compile(r"^\[(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\]")
_READ_RE = re.compile(r"read=(\d+)")
_WORKERS_RE = re.compile(r"workers=(\d+)/(\d+)")
_FLOW_TOP_RE = re.compile(r"FLOW \S+ ([0-9a-f]+) .*?top=([\d.]+)%")


def fmt_rate(bps: float) -> str:
    if bps >= 1048576:
        return f"{bps / 1048576:.2f}M"
    if bps >= 1024:
        return f"{bps / 1024:.0f}K"
    return f"{bps:.0f}B"


def read_tail_lines(path: Path, max_bytes: int = 131072) -> list[str]:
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

        # 1) Snappy 15s / 30s PikPak supply speed from auto_relay.log
        lines = read_tail_lines(LOG_PATH)
        prod_15 = 0
        prod_30 = 0
        workers_str = "-/-"
        latest_top: dict[str, float] = {}
        last_log_age = 999.0

        for line in lines:
            m_ts = _TS_RE.match(line)
            if not m_ts:
                continue
            try:
                ts = datetime.strptime(m_ts.group(1), "%Y-%m-%d %H:%M:%S").timestamp()
            except ValueError:
                continue
            age = now - ts
            if age < last_log_age:
                last_log_age = age

            if " SLOT " in line:
                mw = _WORKERS_RE.search(line)
                if mw:
                    workers_str = f"{mw.group(1)}/{mw.group(2)}"
            elif " FLOW " in line:
                mt = _FLOW_TOP_RE.search(line)
                if mt:
                    latest_top[mt.group(1)] = float(mt.group(2))
            elif " ROLL " in line and " verified " in line:
                if 0 <= age <= 30:
                    mr = _READ_RE.search(line)
                    if mr:
                        b = int(mr.group(1))
                        prod_30 += b
                        if age <= 15:
                            prod_15 += b

        prod_bps = max(prod_15 / 15.0, prod_30 / 30.0) if prod_30 else 0.0

        # 2) Combine relay_state.json metadata with instant 1.5s live qBittorrent upload speeds
        up_bps = 0.0
        net_up_bps = 0.0
        today_gb = 0.0
        tasks: list[dict] = []
        try:
            state = json.loads(STATE_PATH.read_text(encoding="utf-8"))
            daily = state.get("daily_pikpak_pulled_bytes", {})
            today_gb = daily.get(today, 0) / 1e9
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

                buyers = a.get("buyers", {}) or {}
                prog = latest_top.get(
                    h[:10],
                    max((float(b.get("progress", 0)) * 100.0 for b in buyers.values()), default=0.0),
                )
                host = "+".join(map(config.name, machines)) or "?"
                tasks.append(
                    {
                        "host": host,
                        "name": str(a.get("name", h[:10])).replace(".torrent", ""),
                        "prog": prog,
                        "up_bps": task_up,
                        "net_bps": task_net,
                        "fanout": fanout,
                        "cn": live_cn,
                        "grad": int(a.get("graduated_count", 0) or 0),
                    }
                )
            tasks.sort(key=lambda t: (-t["up_bps"], -t["prog"]))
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
            "alive": last_log_age < 45,
            "prod_bps": prod_bps,
            "net_up_bps": net_up_bps,
            "up_bps": up_bps,
            "workers": workers_str,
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
    """Tiny 22px sparkline: supply (cyan), deduplicated net (gold), total upload (green)."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setFixedHeight(20)
        self.prod_hist: list[float] = [0.0] * 36
        self.net_hist: list[float] = [0.0] * 36
        self.up_hist: list[float] = [0.0] * 36

    def push(self, prod_bps: float, net_bps: float, up_bps: float):
        self.prod_hist = (self.prod_hist + [prod_bps])[-36:]
        self.net_hist = (self.net_hist + [net_bps])[-36:]
        self.up_hist = (self.up_hist + [up_bps])[-36:]
        self.update()

    def paintEvent(self, _event):
        p = QPainter(self)
        p.setRenderHint(QPainter.Antialiasing)
        w, h = self.width(), self.height()
        peak = max(1048576.0, max(self.prod_hist), max(self.net_hist), max(self.up_hist))
        step = w / max(1, len(self.prod_hist) - 1)

        def draw_line(vals: list[float], color: QColor):
            path = QPainterPath()
            for idx, v in enumerate(vals):
                x = idx * step
                y = h - 2 - (v / peak) * (h - 4)
                if idx == 0:
                    path.moveTo(x, y)
                else:
                    path.lineTo(x, y)
            p.setPen(QPen(color, 1.6))
            p.drawPath(path)

        draw_line(self.up_hist, QColor("#34d399"))
        draw_line(self.net_hist, QColor("#fbbf24"))
        draw_line(self.prod_hist, QColor("#38bdf8"))


class RelayHUD(QWidget):
    def __init__(self):
        super().__init__()
        self._drag_pos: QPoint | None = None
        self._expanded = False
        self._pinned = True
        self.poller = LivePoller()

        self.setWindowTitle("Cloud2qB")
        self.setAttribute(Qt.WA_TranslucentBackground, True)
        self._apply_flags()

        root = QVBoxLayout(self)
        root.setContentsMargins(10, 8, 10, 8)
        root.setSpacing(4)

        top = QHBoxLayout()
        top.setSpacing(7)

        self.dot = QLabel("●")
        self.dot.setStyleSheet("color: #34d399; font-size: 11px;")
        top.addWidget(self.dot)

        self.lbl_down = QLabel("↓供 0.00M")
        self.lbl_down.setToolTip("PikPak 网盘实际供给（近15s/30s拉片速率）")
        self.lbl_down.setFont(QFont("JetBrains Mono", 9, QFont.Bold))
        self.lbl_down.setStyleSheet("color: #38bdf8;")
        top.addWidget(self.lbl_down)

        self.lbl_net = QLabel("◈净 0.00M")
        self.lbl_net.setToolTip("去重净有效上传（实时总传÷并发接收人数）")
        self.lbl_net.setFont(QFont("JetBrains Mono", 9, QFont.Bold))
        self.lbl_net.setStyleSheet("color: #fbbf24;")
        top.addWidget(self.lbl_net)

        self.lbl_up = QLabel("↑总 0.00M")
        self.lbl_up.setToolTip("Cloud2qB qBittorrent 实时物理上传总速率（1.5s直连刷新）")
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

        self.lbl_meta = QLabel("并发 -/- · 今日 0.0G · 毕业 0 · --:--:--")
        self.lbl_meta.setFont(QFont("Noto Sans CJK SC", 8))
        self.lbl_meta.setStyleSheet("color: #cbd5e1;")
        root.addWidget(self.lbl_meta)

        self.spark = SparkBar(self)
        root.addWidget(self.spark)

        self.lbl_tasks = QLabel("")
        self.lbl_tasks.setFont(QFont("JetBrains Mono", 8))
        self.lbl_tasks.setStyleSheet(
            "color: #e2e8f0; border-top: 1px solid rgba(148,163,184,0.22); padding-top: 5px;"
        )
        self.lbl_tasks.setVisible(False)
        root.addWidget(self.lbl_tasks)

        self.setMinimumWidth(305)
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
        self.lbl_tasks.setVisible(self._expanded)
        self.btn_toggle.setText("▴" if self._expanded else "▾")
        self.adjustSize()

    def refresh(self):
        m = self.poller.snapshot()
        self.dot.setStyleSheet(
            f"color: {'#34d399' if m['alive'] else '#f87171'}; font-size: 11px;"
        )
        self.lbl_down.setText(f"↓供 {fmt_rate(m['prod_bps'])}")
        self.lbl_net.setText(f"◈净 {fmt_rate(m['net_up_bps'])}")
        self.lbl_up.setText(f"↑总 {fmt_rate(m['up_bps'])}")
        self.lbl_meta.setText(
            f"并发 {m['workers']} · 今日 {m['today_gb']:.1f}G · 毕业 {m['grad_today']} · {m['ts_str']}"
        )
        self.spark.push(m["prod_bps"], m["net_up_bps"], m["up_bps"])

        if m["tasks"]:
            rows = []
            for t in m["tasks"]:
                star = f" ★{t['grad']}" if t["grad"] else ""
                rows.append(
                    f"[{t['host']}] {t['name']:<9s} {t['prog']:5.1f}% 净{fmt_rate(t['net_bps']):>6s}/总{fmt_rate(t['up_bps']):>6s} ({t['cn']}国){star}"
                )
            self.lbl_tasks.setText("\n".join(rows))
        else:
            self.lbl_tasks.setText("暂无活跃任务")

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
