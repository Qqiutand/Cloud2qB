"""Cross-module scheduling and accounting regressions; no production environment needed."""

import json
import os
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock, patch

import pikpak_auto_relay as relay
import relay_broker as broker
import relay_metrics as metrics
import relay_policy as policy
from test_book_source import response

H = "a" * 40


class PolicyTests(unittest.TestCase):
    def test_zero_share_leech_and_fake_cn(self):
        ip = "203.0.113.1"
        peer = dict(
            ip=ip,
            progress=0.10,
            uploaded=0,
            downloaded=0,
            flags="d H X",
            client="qBittorrent",
            country_code="CN",
        )
        a = dict(torrent_size_bytes=15 * policy.GIB, fast=True, window=15)
        with patch.object(policy, "FAKE_CN_V4", ("203.0.",)):
            self.assertFalse(policy.domestic(peer))
            policy.initialize(a, {"local": {"test": peer}}, 0)
            policy.observe(
                a, {"local": {"test": dict(peer, progress=0.15, uploaded=512 * policy.MIB)}}, 10
            )
        self.assertIn("zero-share-leech", a["volunteers"][ip]["cheater"])
        self.assertEqual((a["live_real"], a["live_cn"]), (0, 0))

    def test_two_receivers_download_and_counter_reset(self):
        ip = "192.0.2.1"
        peer = dict(ip=ip, progress=0.2, uploaded=0, downloaded=0, flags="d", client="qBittorrent")
        a = dict(torrent_size_bytes=15 * policy.GIB, fast=True, window=15)
        policy.initialize(a, {"local": {"one": peer}}, 0)
        for i, dl in enumerate([32, 32, 5], 1):
            policy.observe(
                a,
                {
                    "local": {"one": dict(peer, uploaded=600 * policy.MIB, progress=0.4)},
                    "remote": {"two": dict(peer, downloaded=dl)},
                },
                i * 5,
            )
        rec = a["volunteers"][ip]
        self.assertEqual(rec["downloaded"], 37)
        self.assertFalse(rec.get("cheater"))

    def test_temporary_bonus_slot_lifecycle(self):
        entry = dict(hash=H, granted=1000)
        self.assertEqual(policy.bonus_slot(entry, False, 1100), (1, entry))
        _, seen = policy.bonus_slot(entry, True, 1200)
        self.assertEqual(policy.bonus_slot(seen, True, 50000), (1, seen))
        self.assertEqual(policy.bonus_slot(seen, False, 1300), (0, None))
        self.assertEqual(policy.bonus_slot(entry, False, 50000), (0, None))

    def test_bonus_cannot_expand_disk_or_other_jobs(self):
        d = relay.QuantifiedRelayDaemon.__new__(relay.QuantifiedRelayDaemon)
        d.client = Mock()
        d.protected = set()
        d.active = {}
        d.probes = {}
        d.remote = None
        d.local_disk = Mock(return_value=(policy.LOCAL_LIMIT, 0))
        with (
            tempfile.TemporaryDirectory() as folder,
            patch.object(relay, "BONUS_SLOTS_PATH", Path(folder) / "grant.json"),
            patch.object(policy, "capacity", return_value=(0, 0)),
        ):
            relay.save_json(
                relay.BONUS_SLOTS_PATH,
                {"local": dict(hash=H, granted=relay.time.time(), budget_gib=100)},
            )
            self.assertEqual(d.capacity("local", H), (1, 0))
            self.assertEqual(d.capacity("local", "b" * 40), (0, 0))
            d.probes[H] = {}
            self.assertEqual(d.bonus_pending(), {H})
            d.probes.clear()
            self.assertEqual(d.bonus_pending(), set())
            self.assertEqual(json.loads(relay.BONUS_SLOTS_PATH.read_text()), {})

    def test_stable_tiebreak_cannot_override_rarity_or_partial_state(self):
        files = [dict(index=0, piece_range=(1, 2))]
        order = broker.prefer_ready([4, 3, 1, 0, 2], [0, 0, 1, 0, 0], [0, 1, 0, 1, 1], files, [0])
        self.assertEqual(order, [0, 1, 4, 3, 2])

    def test_triage_refresh_preserves_previous_snapshot(self):
        with (
            tempfile.TemporaryDirectory() as root,
            patch.object(relay, "TRIAGE_CACHE", Path(root) / "triage.json"),
            patch.object(relay.config, "TRIAGE_URL", "https://example.invalid/catalog"),
            patch.object(relay.bd, "direct") as op,
        ):
            data = json.dumps({"rows": [dict(name="test", btih=H)]}).encode()
            op.return_value.open.side_effect = [response(data), response(b'{"rows":[{}]}')]
            self.assertTrue(relay.refresh_triage_cache())
            self.assertFalse(relay.refresh_triage_cache())
            self.assertFalse(relay.refresh_triage_cache(max_age=0))
            self.assertEqual(relay.TRIAGE_CACHE.read_bytes(), data)
            self.assertEqual(op.return_value.open.call_count, 2)

    def test_discovery_skips_healthy_and_ranks_low_seeders_first(self):
        rows = {
            str(i) * 40: dict(
                btih=str(i) * 40, name=f"r_{i}.torrent", live_seeders=i, live_leechers=i, size_gb=1
            )
            for i in (6, 5, 2, 3, 0, 4, 1)
        }
        with (
            patch.object(relay, "catalog_for_discovery", return_value=rows),
            patch.object(relay, "load_retired_hashes", return_value=set()),
            patch.object(relay, "refresh_triage_cache"),
            patch.object(relay.bd, "settings", return_value={}),
            patch.object(relay, "dav_auth"),
            patch.object(
                relay.ps,
                "webdav_propfind_children",
                return_value=[f"/My Pack/{i}" for i in range(7)],
            ),
        ):
            self.assertEqual(
                [r["live_seeders"] for r in relay.discover_mypack_candidates(set(), {})],
                list(range(6)),
            )


class MetricsTests(unittest.TestCase):
    def test_split_windows_and_no_double_counting(self):
        now = int(relay.time.time())

        def line(age, content):
            return f"[{datetime.fromtimestamp(now - age):%Y-%m-%d %H:%M:%S}] {content}"

        rates = metrics.log_rates(
            [
                line(1, "ROLL local verified read=150 useful=120"),
                line(22, "ROLL local failed read=300 useful=0"),
                line(90, "BD-PULL read=1800"),
                line(90, "BD-ROLL remote verified read=1800 useful=900"),
                line(181, "BD-PULL read=9999"),
                line(-3, "ROLL local read=7777"),
            ],
            now,
        )
        self.assertEqual((rates["prod_bps"], rates["bd_bps"], rates["useful_bps"]), (15, 10, 13))

    def test_uncertain_bytes_and_noncheating_uploads(self):
        task = dict(
            pulled_bytes=30,
            baidu_pulled_bytes=60,
            uncertain_bytes=10,
            baidu_useful_bytes=45,
            pikpak_useful_bytes=15,
            volunteers={"a": dict(uploaded=150), "b": dict(uploaded=999, cheater="rewind")},
        )
        row = metrics.compute_task_metrics(task, 500)
        self.assertEqual(
            (row["useful_ratio"], row["redundant_bytes"], row["leverage"]), (0.6, 40, 1.5)
        )
        self.assertEqual(metrics.aggregate([row])["avg_leverage"], 1.5)

    def test_empty_denominator_does_not_claim_full_efficiency(self):
        self.assertEqual(metrics.compute_task_metrics({}, 0)["useful_ratio"], 0)
        self.assertEqual(metrics.aggregate([])["avg_leverage"], 0)

    def test_historical_summary_ignores_bad_records(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "counters.jsonl"
            path.write_text('{"status":"HIT","size":400}\n{}\ninvalid\n{"status":"MISS"}\n')
            self.assertEqual(metrics.historical_hits(path), dict(hits=1, misses=1, hit_bytes=400))

    def test_inline_hud_bar(self):
        try:
            from relay_hud import QApplication, TaskRowWidget
        except ModuleNotFoundError as e:
            if e.name != "PySide6":
                raise
            self.skipTest("Optional Qt module unavailable")
        with patch.dict(os.environ, {"QT_QPA_PLATFORM": "offscreen"}):
            app = QApplication.instance() or QApplication([])
            row = TaskRowWidget()
            row.update_data(
                dict(
                    metrics.compute_task_metrics({}, 1),
                    cloud="BD",
                    host="remote",
                    name="test",
                    prog=98.5,
                    grad=0,
                    cn=1,
                    net_bps=0,
                    up_bps=0,
                )
            )
            self.assertEqual((row.bar.width(), row.bar.height()), (46, 4))
            self.assertEqual(row.bar._prog, 98.5)
            row.close()
            app.processEvents()


class PrivateConfigTests(unittest.TestCase):
    def test_main_config_requires_owner_only_mode_and_rejects_symlinks(self):
        import runpy

        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "settings.json"
            path.write_text("{}")
            with patch.dict(os.environ, {"CLOUD2QB_CONFIG": str(path)}):
                path.chmod(0o644)
                with self.assertRaises(PermissionError):
                    runpy.run_path(relay.config.__file__)
                path.chmod(0o600)
                self.assertEqual(runpy.run_path(relay.config.__file__)["settings"], {})
                real = path.rename(path.with_suffix(".real"))
                path.symlink_to(real)
                with self.assertRaises(OSError):
                    runpy.run_path(relay.config.__file__)

    def test_examples_are_disabled_and_credential_free(self):
        root = Path(__file__).parent
        cfg = json.loads((root / "config.example.json").read_text())
        self.assertFalse(cfg["remote"]["enabled"])
        self.assertFalse(cfg["ai"]["api_key"])
        for role in ("local", "remote", "webdav"):
            self.assertFalse(cfg[role]["username"] or cfg[role]["password"])
        webdav = json.loads((root / "examples/openlist_webdav.example.json").read_text())
        self.assertFalse(webdav["enabled"] or webdav["password"] or webdav["allowed_hashes"])
        self.assertFalse(
            any(v for k, v in webdav.items() if k.startswith("auto_") and type(v) is bool)
        )
