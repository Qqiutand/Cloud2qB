"""Offline unit tests for DeepSeek Flash multimodal review & permanent snapshot archive."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import relay_ai_review as ai


class AiReviewTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        for attr, val in (
            ("PIKPAK_DIR", root),
            ("SNAPSHOT_DIR", root / "snapshots"),
            ("AI_REVIEWS_JSONL", root / "ai_reviews.jsonl"),
            ("ARCHIVE_JSONL", root / "archive_records.jsonl"),
            ("ARCHIVE_MD", root / "RESCUE_ARCHIVE_REPORT.md"),
        ):
            p = patch.object(ai, attr, val)
            p.start()
            self.addCleanup(p.stop)

    def _sample_peers(self, up_bps=0):
        return {
            "p1": dict(
                ip="2409::1",
                port=40241,
                country_code="CN",
                flags="d H X E",
                client="qBittorrent/4.6.4",
                progress=0.996,
                dl_speed=0,
                up_speed=up_bps,
                downloaded=20 * 1024**2,
                uploaded=200 * 1024**2,
                relevance=0.9,
            ),
            "p2": dict(
                ip="198.51.100.42",
                port=6891,
                country_code="NL",
                flags="d H X",
                client="libtorrent/2.0.7.0",
                progress=0.197,
                dl_speed=0,
                up_speed=0,
                downloaded=8 * 1024**2,
                uploaded=4 * 1024**2,
                relevance=0.2,
            ),
            "p3": dict(
                ip="192.0.2.3",
                port=6881,
                country_code="CZ",
                flags="H X",
                client="metaseeder 0.1",
                progress=0.0,
                dl_speed=0,
                up_speed=0,
                downloaded=0,
                uploaded=0,
                relevance=0.0,
            ),
        }

    def test_capture_and_render_snapshot_png_with_10_frames(self):
        t = dict(state="downloading", progress=0.12, num_seeds=1, num_complete=2, dlspeed=0, upspeed=0)
        pa = [0] * 10 + [1] * 30 + [2] * 40 + [4] * 160
        frames = [
            ai.capture_frame("local", t, self._sample_peers(0), pa, needed=10, pulled_bytes=40 * 1024**2, now=1700000000 + i * 15)
            for i in range(10)
        ]
        self.assertEqual(frames[0]["cn_v6_waiters"], 1)
        self.assertEqual(frames[0]["live_waiters"], 2)
        self.assertEqual(frames[0]["zero_pieces"], 10)
        out = ai.SNAPSHOT_DIR / "test_10.png"
        png = ai.render_snapshot_png(
            "r_1000.torrent", "a" * 40, "连续10帧0速审核", frames[-1], timeline=frames, size_gib=31.08, out_path=out
        )
        self.assertTrue(png.startswith(b"\x89PNG\r\n\x1a\n"))
        self.assertTrue(out.is_file() and out.stat().st_size > 5000)

    def test_review_pause_and_failsafe(self):
        t = dict(state="downloading", progress=0.12, num_seeds=0, num_complete=0, dlspeed=0, upspeed=0)
        frames = [ai.capture_frame("local", t, self._sample_peers(0), [0] * 50, needed=50, now=1700000000 + i * 15) for i in range(10)]
        vols = [dict(ip_mask="2409::/48", domestic=True, first_prog=0.96, max_prog=0.996, uploaded=200 * 1024**2, client="qB")]
        with patch.object(
            ai,
            "call_deepseek_json",
            return_value=dict(ok=True, data=dict(decision="pause", confidence=0.92, reason="连续10帧无国内有效请求"), elapsed=2.1),
        ):
            res = ai.review_pause("r_2000.torrent", "b" * 40, 29.3, frames, vols)
        self.assertTrue(res["ok"])
        self.assertEqual(res["decision"], "pause")
        self.assertIsNotNone(res["snapshot"])
        # API error must fail-safe to continue (never delete!)
        with patch.object(ai, "call_deepseek_json", return_value=dict(ok=False, error="timeout", elapsed=35.0)):
            res2 = ai.review_pause("r_2000.torrent", "b" * 40, 29.3, frames, vols)
        self.assertFalse(res2["ok"])
        self.assertEqual(res2["decision"], "continue")

    def test_archive_report_preserves_before_and_after(self):
        ai.upsert_archive_record(
            dict(
                run_id="c" * 40 + ":100",
                btih="c" * 40,
                name="r_1000.torrent",
                machines="local",
                torrent_size_gib=31.08,
                started_at="2026-12-24T11:52:31",
                ended_at=None,
                end_reason="进行中",
                start_situation="3人下载",
                start_seed_count=2,
                pikpak_pulled_gib=0.2,
                uploaded_gib=0.5,
                freed_gib=0.0,
                freed_local_gib=0.0,
                freed_remote_gib=0.0,
                start_snapshot="snapshots/start.png",
            )
        )
        ai.upsert_archive_record(
            dict(
                run_id="c" * 40 + ":100",
                btih="c" * 40,
                name="r_1000.torrent",
                machines="local",
                torrent_size_gib=31.08,
                started_at="2026-12-24T11:52:31",
                ended_at="2026-12-24T13:55:49",
                end_reason="毕业",
                pikpak_pulled_gib=0.97,
                uploaded_gib=3.865,
                freed_gib=1.926,
                freed_local_gib=1.926,
                freed_remote_gib=0.0,
                end_snapshot="snapshots/end.png",
                attributed_peers=["120.245.111.x (96.91% → 100%, 295.0 MiB)"],
                volunteers_final=[
                    dict(ip_mask="120.245.111.x", domestic=True, client="qB/4.6.4", first_prog=0.969, max_prog=1.0, uploaded=295 * 1024**2, graduated=True)
                ],
            )
        )
        text = ai.ARCHIVE_MD.read_text(encoding="utf-8")
        self.assertIn("![开始快照](snapshots/start.png)", text)
        self.assertIn("![结束快照](snapshots/end.png)", text)
        self.assertIn("✅ 毕业", text)
        self.assertIn("120.245.111.x", text)


if __name__ == "__main__":
    unittest.main()
