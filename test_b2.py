import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

import libtorrent as lt
import pikpak_auto_relay as relay
import relay_b2 as b2
import relay_history as history
import relay_policy as p
from test_policy import peer


class Swarm(TestCase):
    def sample(self, progress, counts, holes):
        hist = []
        for i, (prog, seeds, gaps) in enumerate(zip(progress, counts, holes)):
            peers = [peer("2409::1", prog), peer("2001:da8::1", prog), peer("2409::2", 0.9, client="PCDN")]
            evidence = b2.observe(hist, 15 * i, peers, seeds, [seeds + int(j not in gaps) for j in range(1000)])
            if i < 2:
                self.assertIsNone(evidence)
        return evidence

    def test_priority_and_observed_external_coverage(self):
        holes = [{0, 1}, {1, 2}, {1}]
        result = self.sample([0.998] * 3, [0] * 3, holes)
        self.assertEqual(
            (result["priority"], result["common"], result["missing"], result["coverage"]), (0, {1}, 1, False)
        )
        self.assertEqual(self.sample([0.4] * 3, [0] * 3, holes)["priority"], 1)
        self.assertEqual(self.sample([0.4] * 3, [0, 1, 0], holes)["priority"], 2)
        self.assertEqual(self.sample([0.4] * 3, [1] * 3, holes)["priority"], 2)
        self.assertEqual(self.sample([0.4, 0.5, 0.6], [1] * 3, holes)["priority"], 3)
        healthy = self.sample([0.4, 0.5, 0.6], [2] * 3, holes)
        self.assertEqual((healthy["priority"], healthy["common"], healthy["coverage"]), (3, set(), True))
        self.assertIsNone(self.sample([0.5] * 3, [0] * 3, [{0}, {1}, {2}])["coverage"])
        a = dict(machines=["local"], coverage_sample=healthy)
        self.assertTrue(b2.recovery(a, 40))
        self.assertIsNone(b2.recovery(a, 100))
        a["machines"].append("remote")
        self.assertIsNone(b2.recovery(a, 40))

    def test_outage_and_pcdn_are_not_evidence(self):
        hist = []
        for now in (0, 15, 100, 115):
            self.assertIsNone(b2.observe(hist, now, [peer("2409::1", 0.5)], 0, [0, 1]))
        self.assertIsNone(b2.observe(hist, 130, [peer("2409::2", 0.5, client="PCDN")], 0, [0, 1]))
        self.assertEqual(hist, [])
        self.assertIsNone(b2.observe(hist, 145, [peer("2409::1", 0.5)], 0, [0, 0]))
        self.assertEqual(hist, [])

    def test_rank_and_edu(self):
        rows = [
            dict(
                swarm=p.snapshot([peer("2409::1", 0.8), peer(ip, 0.7)]),
                rescue_priority=priority,
                name="pack",
                torrent_size_bytes=100,
            )
            for priority, ip in [(1, "2001:da8::1"), (1, "2409::2"), (0, "2409::2")]
        ]
        self.assertEqual(sorted(rows, key=p.rank), [rows[2], rows[0], rows[1]])

    def test_progress_above_999_still_targeted(self):
        pa = [2] * 9999 + [1]
        self.assertEqual(b2.ranked(0.9999, pa, [0] * 10000, 1), [9999])
        self.assertEqual(b2.ranked(0.9999, pa, [0] * 9999 + [2], 1), [])


class Planning(TestCase):
    def setUp(self):
        self.size = 4 * p.MIB
        # Cross-file first piece, large middle file, short final piece.
        sizes = [1, 9 * self.size - 1, 10]
        self.raw = lt.bencode(
            {
                b"info": {
                    b"name": b"root",
                    b"files": [{b"path": [str(i).encode()], b"length": size} for i, size in enumerate(sizes)],
                    b"piece length": self.size,
                    b"pieces": b"x" * 200,
                }
            }
        )
        self.ti = lt.torrent_info(lt.bdecode(self.raw))
        self.h = str(self.ti.info_hash())
        self.fs = [
            dict(index=i, name=f"root/{i}", size=size, piece_range=span, progress=0)
            for i, (size, span) in enumerate(zip(sizes, [[0, 0], [0, 8], [9, 9]]))
        ]
        self.scan = dict(
            piece_size=self.size, availability=[0] * 9 + [2], states=[0] * 10, targets=[0, 1, 9], progress=0.99
        )

    def test_precise_and_cross_file(self):
        order = b2.plan(self.ti, self.fs, self.scan, set(), 2, 2 * self.size, 100 * p.MIB)
        self.assertEqual(order["payload"], 2 * self.size)
        self.assertGreater(p.planned(order["items"]), order["payload"])
        self.assertEqual([j["piece"] for j in order["pending_ranges"]], [0, 1])
        self.assertEqual([f["length"] for f in order["pending_ranges"][0]["parts"]], [1, self.size - 1])
        self.assertIsNone(b2.piece_job(self.ti, self.fs, 0, 0))
        self.assertEqual(b2.piece_job(self.ti, self.fs, 9, 1)["length"], 10)
        self.assertFalse(b2.plan(self.ti, self.fs, self.scan, set(), 2, 2 * self.size, 32 * p.MIB)["items"])
        self.assertFalse(b2.plan(None, self.fs, self.scan, set(), 2, 2 * self.size, 100 * p.MIB, True)["items"])
        self.scan.update(targets=[4])
        more = b2.plan(self.ti, self.fs, self.scan, {0, 1}, 2, self.size, 50 * p.MIB)
        self.assertEqual(more["pending_ranges"][0]["piece"], 4)

    def test_quotas_and_verification(self):
        a = dict(
            btih=self.h,
            fast=True,
            window=15,
            torrent_size_bytes=20 * p.GIB,
            pulled_bytes=p.GIB,
            batches={"remote": dict(phase="pulling", limit=50, items=[], credited=12)},
        )
        self.assertEqual(b2.allowance(a, "local"), 2 * p.GIB - 38)
        self.assertEqual(b2.allowance(a, "remote"), 2 * p.GIB)
        self.assertEqual([b2.batch_size(x, p.GIB) // p.MIB for x in (0.8, 0.90, 0.99)], [500, 128, 1024])
        for _ in range(2):
            self.assertEqual(b2.confirm(a, dict(patched_ids=[1, 3]), [2, 2, 2, 0]), (1, 1))
        self.assertEqual(a["reintroduced_ids"], [1])

    def test_storage_and_bootstrap(self):
        sentinel, plans = b2.bootstrap(
            self.fs, self.scan["availability"], {"local": p.GIB, "remote": p.GIB}, self.size
        )
        self.assertEqual(sentinel, 2)
        self.assertNotEqual(plans["local"][0]["index"], plans["remote"][0]["index"])
        a = dict(
            machines=["local"],
            plans=plans,
            b2_selected={"local": self.size},
            batches={"local": dict(payload=10, scratch=50, phase="pulling")},
        )
        self.assertEqual(p.local_charge({}, {self.h: a}, 0, 100), self.size + 160)
        self.assertEqual(p.local_charge({self.h: dict(size=self.size)}, {self.h: a}, 0, 100), self.size + 160)

    def test_archive_survives_probe_exit(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            cli = Mock()
            cli.get_bytes.return_value = self.raw
            task = dict(btih=self.h, name="pack", added_ts=10, meta_ready_ts=100)
            history.archive(root, cli, task, p.GIB)
            archive = root / task["metadata_file"]
            self.assertEqual(archive.read_bytes(), self.raw)
            self.assertEqual(archive.stat().st_mode & 0o777, 0o600)
            history.render(root, [], {}, {self.h: task})
            history.render(root, [dict(btih=self.h, name="pack", timestamp="after", end_reason="拒绝")], {}, {})
            self.assertEqual(
                json.loads((root / "probe_history.jsonl").read_text())["metadata_file"], task["metadata_file"]
            )
            self.assertIn(task["metadata_file"], (root / "probe_history.md").read_text())
            with self.assertRaises(ValueError):
                history.archive(root, cli, dict(btih="b" * 40), p.GIB)


class Clocks(TestCase):
    def test_metadata_has_no_deadline(self):
        h = "a" * 40
        d = relay.QuantifiedRelayDaemon.__new__(relay.QuantifiedRelayDaemon)
        d.local = Mock()
        d.local.torrents.return_value = {h: {}}
        d.owned = Mock(return_value=dict(pieces_num=0, state="metaDL"))
        d.cooldowns = {}
        d.reject = Mock()
        probe = dict(btih=h, added_ts=0)
        with patch.object(relay, "candidates", return_value={h: {}}), patch.object(relay, "log"):
            d.probe(probe)
        d.reject.assert_not_called()
        self.assertNotIn("meta_ready_ts", probe)
        self.assertFalse(p.probe_expired(probe, 100000))
        probe.update(meta_ready_ts=100000, zero_prio_set=True)
        self.assertFalse(p.probe_expired(probe, 100000 + p.PROBE_IDLE - 1))
        self.assertTrue(p.probe_expired(probe, 100000 + p.PROBE_IDLE))
        probe["seen_edu"] = True
        self.assertFalse(p.probe_expired(probe, 100000 + p.PROBE_EDU - 1))
        self.assertTrue(p.probe_expired(probe, 100000 + p.PROBE_EDU))

    def test_only_deliverable_intervals_count(self):
        t = dict(state="downloading", pieces_num=100, pieces_have=0)
        cn = dict(peer("2001:da8::1", 0.9), relevance=1)
        self.assertFalse(p.can_supply(t, [cn]))
        t["pieces_have"] = 10
        self.assertTrue(p.can_supply(t, [cn]))
        self.assertFalse(p.can_supply(t, [dict(cn, relevance=80 / 90)]))
        self.assertFalse(p.can_supply(t, [dict(cn, client="PCDN")]))
        self.assertFalse(p.can_supply(dict(t, state="checkingDL"), [cn]))
        a = dict(fast=False, stable=0, online=0, domestic_bytes=0, trial_passed=False, empty_since=None)
        for now, ready in [
            (0, False),
            (900, False),
            (1000, True),
            (1010, True),
            (1020, False),
            (2000, True),
            (2010, True),
        ]:
            a["domestic_bytes"] = now * 310 * 1024
            p.trial_tick(a, now, ready)
        self.assertIsNone(p.verdict(a, 2010))
        self.assertEqual((a["trial_seconds"], a["trial_bytes"]), (20, 20 * 310 * 1024))
        self.assertFalse(a["trial_passed"])


class Conservation(TestCase):
    def test_account_includes_both_machines_and_releases_reservations(self):
        local = dict(phase="pulling", limit=40, credited=10)
        remote = dict(phase="between", limit=50, credited=20)
        active = {"a": dict(batches={"local": local}), "b": dict(batches={"remote": remote})}
        daily = {"day1": b2.ACCOUNT_CAP - 100, "day2": 30}
        self.assertEqual(b2.shared_remaining(daily, active, prior=5, uncertain=3), 2)
        remote["phase"] = "staged"
        self.assertEqual(b2.shared_remaining(daily, active, prior=5, uncertain=3), 32)
        daily["day3"] = 50
        self.assertEqual(b2.shared_remaining(daily, active), 0)

    def test_dispatch_five_then_recheck_for_seeds_and_bt_arrivals(self):
        state = dict(remaining=[dict(piece=i) for i in range(24)])
        self.assertTrue(b2.wave(state, dict(ts=10, priority=0, targets=list(range(24)))))
        self.assertEqual([j["piece"] for j in state["pending_ranges"]], list(range(5)))
        self.assertTrue(b2.wave(state, dict(ts=25, priority=1, targets=list(range(12, 24)))))
        self.assertEqual([j["piece"] for j in state["pending_ranges"]], list(range(12, 17)))
        self.assertFalse(b2.wave(state, dict(ts=40, priority=2, targets=list(range(24)))))
        self.assertEqual(state["remaining"], [])

    def test_no_dav_for_seeded_swarm_or_exhausted_quota(self):
        d = relay.QuantifiedRelayDaemon.__new__(relay.QuantifiedRelayDaemon)
        d.client = Mock()
        a = dict(btih="a" * 40, download_mode=b2.MODE, fast=True, window=15, torrent_size_bytes=p.GIB)
        scan = dict(ts=20, targets=[0], priority=2)
        d.scans = {(a["btih"], "remote"): scan}
        with patch.object(relay.time, "time", return_value=22):
            self.assertFalse(d.schedule(a, "remote", {}))
            d.client.assert_not_called()
            scan["priority"] = 0
            d.downlink_room = Mock(return_value=0)
            self.assertFalse(d.schedule(a, "remote", {}))
            d.client.return_value.files.assert_not_called()

    def test_wave_meter_does_not_count_prior_requests_twice(self):
        d = relay.QuantifiedRelayDaemon.__new__(relay.QuantifiedRelayDaemon)
        d.save = Mock()
        d.account = Mock()
        d.client = Mock()
        d.scans = {}
        h = "a" * 40
        state = dict(
            phase="pulling",
            remaining=[dict(piece=2)],
            pending_ranges=[dict(piece=1)],
            credited=16,
            items=[dict(index=1)],
        )
        task = dict(btih=h, batches={"local": state})
        future = Mock()
        future.result.return_value = dict(pulled=20, failed=0, verified=[dict(index=1, piece=1)])
        d.jobs = {(h, "local"): future}
        d.batch_step(task, "local", [])
        self.assertEqual(state["phase"], "between")
        d.account.assert_called_once_with(task, 4)
        d.scans[h, "local"] = dict(ts=30, priority=3, targets=[])
        d.owned = Mock(return_value=dict(state="downloading", upspeed=1000))
        with patch.object(relay.time, "time", return_value=31):
            d.batch_step(task, "local", [])
        self.assertEqual(state["phase"], "staged")
        self.assertEqual([j["piece"] for j in state["ranges"]], [1])
        d.client.return_value.action.assert_not_called()

    def test_fallback_never_downloads_a_whole_file_for_one_hole(self):
        size = 4 * p.MIB
        fs = [
            dict(index=0, size=3 * size, piece_range=[0, 2], name="x/a", progress=0),
            dict(index=1, size=size, piece_range=[3, 3], name="x/b", progress=0),
        ]
        scan = dict(targets=[1], progress=0.5, availability=[2, 0, 2, 1], states=[0] * 4, piece_size=size)
        self.assertFalse(b2.plan(None, fs, scan, set(), 1, p.GIB, p.GIB, True)["items"])
        scan.update(targets=[0, 1, 2], availability=[0, 0, 0, 1])
        self.assertEqual(b2.plan(None, fs, scan, set(), 1, p.GIB, p.GIB, True)["payload"], 3 * size)

    def test_ordinary_trial_waits_instead_of_refilling(self):
        d = relay.QuantifiedRelayDaemon.__new__(relay.QuantifiedRelayDaemon)
        d.client = Mock()
        d.downlink_room = Mock(return_value=p.GIB)
        task = dict(
            btih="a" * 40,
            fast=False,
            trial_ready=True,
            trial_passed=False,
            window=15,
            torrent_size_bytes=25 * p.GIB,
            download_mode=b2.MODE,
        )
        d.scans = {(task["btih"], "remote"): dict(ts=25, priority=1, targets=[1], piece_size=4 * p.MIB)}
        with patch.object(relay.time, "time", return_value=26):
            self.assertFalse(d.schedule(task, "remote", {}))
        d.client.return_value.files.assert_not_called()


class BtFirst(TestCase):
    def test_host_before_download(self):
        task = dict(btih="b" * 40, swarm={"cn6": 1}, torrent_size_bytes=8 * p.GIB)
        space = {"local": (1, 100 * p.GIB), "remote": (1, 50 * p.GIB)}
        self.assertEqual(p.bt_hosts(task, space), ["remote"])
        space["local"] = (2, 100 * p.GIB)
        self.assertEqual(p.bt_hosts(task, space), ["local"])
        space["local"] = (2, p.GIB)
        self.assertEqual(p.bt_hosts(task, space), ["remote"])
        task["swarm"]["cn6"] = 5
        self.assertEqual(set(p.bt_hosts(task, space)), {"local", "remote"})
        task["bt_wanted"] = 10
        self.assertEqual(p.bt_hosts(task, space), ["local"])
        self.assertEqual(p.bt_hosts(task, {"remote": (1, 50 * p.GIB)}), [])

    def test_warming_probe_counts_as_real_download(self):
        probes = {"warm": {"bt_wanted": 10 * p.GIB}, "metadata": {}}
        ts = {
            h: dict(size=n * p.GIB, total_size=15 * p.GIB, completed=0)
            for h, n in [("warm", 4), ("metadata", 0), ("other-job", 2)]
        }
        self.assertEqual(p.capacity("local", ts, {}, probes), (1, 244 * p.GIB))
        self.assertEqual(p.capacity("remote", {}, {}, probes, 100 * p.GIB), (5, 50 * p.GIB))

    def test_no_dav_cap_on_qb_selection(self):
        fs = [dict(index=i, name=f"root/{i}", size=3 * p.GIB, piece_range=[3 * i, 3 * i + 2]) for i in range(12)]
        sentinel, plans = b2.bt_plan(fs, [1] * 36, p.GIB, {"remote": 40 * p.GIB})
        self.assertEqual(len(plans["remote"]), 11)
        self.assertNotIn(sentinel, {f["index"] for f in plans["remote"]})
        self.assertGreater(p.planned(plans["remote"]), p.ceiling(36 * p.GIB, True))
        _, small = b2.bt_plan(fs, [1] * 36, p.GIB, {"remote": 7 * p.GIB})
        self.assertEqual(p.planned(small["remote"]), 6 * p.GIB)
        _, split = b2.bt_plan(fs, [1] * 36, p.GIB, {"remote": 40 * p.GIB, "local": 40 * p.GIB})
        self.assertEqual(len({f["index"] for items in split.values() for f in items}), 11)
        self.assertEqual(sum(len(items) for items in split.values()), 11)

    def test_bt_plan_prefers_high_availability_sentinel(self):
        fs = [dict(index=i, name=f"root/{i}", size=3 * p.GIB, piece_range=[3 * i, 3 * i + 2]) for i in range(4)]
        # File 0 has low avail=1 (only seed), file 2 has high avail=5 (all waiters hold it).
        pa = [1, 1, 1, 2, 2, 2, 5, 5, 5, 3, 3, 3]
        sentinel, plans = b2.bt_plan(fs, pa, p.GIB, {"remote": 40 * p.GIB})
        self.assertEqual(sentinel, 2)
        self.assertNotIn(2, {f["index"] for f in plans["remote"]})

    def test_rotate_sentinel_unblocks_target_and_falls_back_to_release(self):
        fs = [dict(index=i, name=f"root/{i}", size=3 * p.GIB, piece_range=[3 * i, 3 * i + 2]) for i in range(4)]
        # Sentinel is file 0 (pieces 0..2, avail=1); file 2 (pieces 6..8, avail=5) has interior piece 7 not downloaded.
        pa = [1, 1, 1, 1, 1, 1, 5, 5, 5, 4, 4, 4]
        plans = {"remote": [b2.file_row(f, pa) for f in fs if f["index"] != 0]}
        have = [0] * 12
        rotated = b2.rotate_sentinel(fs, pa, p.GIB, plans, "remote", 0, have, wanted_pieces={1}, min_floor=1)
        self.assertIsNotNone(rotated)
        new_sentinel, new_plan, new_bytes, delta = rotated
        self.assertEqual(new_sentinel, 2)
        self.assertIn(0, {f["index"] for f in new_plan})
        self.assertNotIn(2, {f["index"] for f in new_plan})
        self.assertEqual(new_bytes, 9 * p.GIB)
        self.assertEqual(delta, 0)
        # If no uncompleted replacement exists (all other interior pieces already state==2):
        have_done = [0, 0, 0] + [2] * 9
        self.assertIsNone(
            b2.rotate_sentinel(fs, pa, p.GIB, plans, "remote", 0, have_done, wanted_pieces={1}, min_floor=1, allow_release=False)
        )
        # Only release sentinel during final graduation sprint when all remaining targets are inside sentinel.
        self.assertIsNone(
            b2.rotate_sentinel(fs, pa, p.GIB, plans, "remote", 0, have_done, wanted_pieces={1, 4}, min_floor=1, allow_release=True)
        )
        released = b2.rotate_sentinel(
            fs, pa, p.GIB, plans, "remote", 0, have_done, wanted_pieces={1}, min_floor=1, allow_release=True
        )
        self.assertIsNotNone(released)
        self.assertIsNone(released[0])
        self.assertIn(0, {f["index"] for f in released[1]})
        self.assertEqual(released[3], 3 * p.GIB)
