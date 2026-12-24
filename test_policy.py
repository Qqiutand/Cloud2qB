import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, Mock

import pikpak_auto_relay as relay
from tools import relay_batch as batch
import relay_policy as p


def peer(ip, progress, uploaded=0, country="CN", client="qBittorrent"):
    return dict(ip=ip, progress=progress, country_code=country, uploaded=uploaded, client=client)


def files(n):
    return [dict(name=f"root/file{i}", size=p.GIB, index=i, progress=0, piece_range=[i, i]) for i in range(n)]


class Limits(unittest.TestCase):
    def test_exclusions(self):
        for word in p.BLOCKED:
            self.assertTrue(p.forbidden(dict(source=word)))
            self.assertTrue(p.forbidden(dict(name=word)))
        self.assertTrue(p.forbidden(dict(num_files=7001)))
        self.assertFalse(p.forbidden(dict(num_files=7000)))

    def test_capacity(self):
        ts = {
            h: dict(size=sz * p.GIB, total_size=sz * p.GIB, completed=0, state="stalledUP")
            for h, sz in [("other-job", 25), ("probe", 0), ("managed", 0), ("external", 200)]
        }
        active = {"managed": dict(machines=["local"], plans={"local": files(30)})}
        self.assertEqual(p.capacity("local", ts, active, {"probe"}), (0, 0))
        self.assertEqual(p.capacity("remote", {}, active, {}, 51 * p.GIB), (5, p.GIB))
        self.assertEqual(p.capacity("remote", {}, active, {}, 49 * p.GIB), (5, 0))
        self.assertEqual(p.max_downloads("local"), 3)
        self.assertEqual(p.max_downloads("remote"), 5)

    def test_sentinel_rare_and_split(self):
        fs = files(100)
        pa = [1] + [0] * 99
        self.assertIsNone(p.make_plan(fs, [0] * 100, True, {"a": p.GIB})[0])
        budgets = {"a": 100 * p.GIB, "b": 100 * p.GIB}
        sentinel, plans = p.make_plan(fs, pa, True, budgets)
        self.assertEqual(sentinel, 0)
        self.assertEqual(sum(map(p.planned, plans.values())), 15 * p.GIB)
        _, plans = p.make_plan(fs, pa, True, budgets, 20, plans, sentinel)
        ids = [f["index"] for seq in plans.values() for f in seq]
        self.assertNotIn(0, ids)
        self.assertEqual(len(set(ids)), 20)
        self.assertEqual(p.ceiling(100 * p.GIB, True, 45), 40 * p.GIB)
        self.assertEqual(p.ceiling(100 * p.GIB, False), 60 * p.GIB)
        for f in fs:
            f["size"] = 200 * p.MIB
        _, plans = p.make_plan(fs, pa, False, {"a": p.GIB})
        self.assertLessEqual(p.planned(plans["a"]), p.GIB)
        self.assertEqual(len(p.next_batch(plans["a"], fs, [])), 2)

    def test_swarm(self):
        swarm = p.snapshot(
            [
                peer("2001:db8::3", 0.97),
                peer("2409::1", 0.95),
                peer("2409::1", 0.95),
                peer("203.0.113.1", 0),
                peer("203.0.113.2", 0.85, client="pcdn"),
            ]
        )
        self.assertEqual((swarm["real"], swarm["cn6"], swarm["cn"], swarm["priority"]), (2, 1, 1, True))


class Observation(unittest.TestCase):
    def setUp(self):
        self.a = dict(fast=True, torrent_size_bytes=20 * p.GIB, window=15)
        self.initial = {
            "local": {"a": peer("2409::1", 0.95), "b": peer("203.0.113.3", 0.95), "c": peer("203.0.113.1", 1)}
        }
        p.initialize(self.a, self.initial, 0)

    def test_hold_reconnect_and_initial_seed(self):
        a = self.a
        p.observe(a, {"local": {"a": peer("2409::1", 0.99, 70 * p.MIB)}}, 10)
        live = {
            "local": {
                "d": peer("2409::1", 1, 30 * p.MIB),
                "b": peer("203.0.113.3", 1, 102 * p.MIB),
                "c": peer("203.0.113.1", 1, 200 * p.MIB),
            }
        }
        p.observe(a, live, 20)
        self.assertEqual(a["online"], 2)
        self.assertNotIn("203.0.113.1", a["volunteers"])
        for t in range(30, 311, 10):
            p.observe(a, live, t)
        p.observe(a, {}, 320)
        p.observe(a, live, 330)
        self.assertIsNone(p.verdict(a, 330))
        for t in range(340, 631, 10):
            p.observe(a, live, t)
        self.assertEqual(p.verdict(a, 630), "毕业")

    def test_exact_completion_and_domestic(self):
        p.observe(
            self.a,
            {"local": {"a": peer("2409::1", 0.9999, 100 * p.MIB), "e": peer("2001:db8::1", 0.75, 400 * p.MIB)}},
            10,
        )
        self.assertEqual(self.a["online"], 0)
        self.assertEqual(self.a["domestic_bytes"], 100 * p.MIB)

    def test_timers(self):
        a = self.a
        self.assertIsNone(p.verdict(a, 599))
        self.assertEqual(p.verdict(a, 600), "expand")
        a["window"] = 40
        self.assertIsNone(p.verdict(a, 899))
        self.assertEqual(p.verdict(a, 900), "放弃·没进展")
        a.update(last_progress_ts=850, empty_since=400, live_real=0)
        self.assertIsNone(p.verdict(a, 999))
        self.assertEqual(p.verdict(a, 1000), "放弃·没人等")
        a.update(empty_since=None, fast=False, trial_seconds=600, trial_bytes=0)
        self.assertEqual(p.verdict(a, 600), "放弃·没进展")
        a.update(trial_bytes=600 * 300 * 1024)
        self.assertIsNone(p.verdict(a, 600))
        a["low_seconds"] = 1799
        self.assertIsNone(p.verdict(a, 2399))
        a["low_seconds"] = 1800
        self.assertEqual(p.verdict(a, 2400), "放弃·没进展")

    def test_fallback(self):
        d = relay.QuantifiedRelayDaemon.__new__(relay.QuantifiedRelayDaemon)
        d.save = Mock()
        d.prepare = Mock()
        a = dict(btih="a" * 40, download_mode=relay.MODE_A, ws_last=100, ws_since=0, plans={})
        with (
            patch.object(relay, "webseed_health", return_value={"per_torrent_bytes": {a["btih"]: 100}}),
            patch.object(relay, "log"),
            patch.object(relay.time, "time", return_value=120),
        ):
            d.transfer(a)
        self.assertEqual(a["download_mode"], relay.MODE_B)


class HardLink(unittest.TestCase):
    def test_worker(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            h = "b" * 40
            src = root / "_staging" / h / "root/file"
            dst = root / "data/.incomplete/root/file"
            src.parent.mkdir(parents=True)
            dst.parent.mkdir(parents=True)
            src.write_bytes(b"new")
            dst.write_bytes(b"old")
            inode = src.stat().st_ino
            with patch.object(batch.ps, "PIKPAK_DIR", root), patch.object(batch.ps, "DATA_DIR", root / "data"):
                batch.run("local", "link", h, [dict(name="root/file", index=1, size=3)], skip=[])
            self.assertFalse(src.exists())
            self.assertEqual(dst.stat().st_ino, inode)
            self.assertFalse(batch.safe_name("../file"))
            self.assertFalse(batch.safe_name("/file"))


class Safety(unittest.TestCase):
    def test_qbt_rounding(self):
        fs = files(4)
        for f in fs:
            f["size"] = 1
        sentinel, plans = p.make_plan(fs, [2, 0, 0, 0], False, {"local": 2 * p.MIB + 2}, piece_size=p.MIB)
        self.assertEqual(sentinel, 0)
        self.assertEqual(len(plans["local"]), 2)

    def test_dont_recredit_reconnect(self):
        a = dict(torrent_size_bytes=10 * p.GIB, fast=True, window=15)
        raw = {"remote": {"port1": peer("2408::1", 0.95, 50 * p.MIB)}}
        p.initialize(a, raw, 0)
        p.observe(a, {}, 1)
        p.observe(a, raw, 2)
        self.assertEqual(a["domestic_bytes"], 0)
        raw["remote"]["port1"]["uploaded"] = 70 * p.MIB
        p.observe(a, raw, 3)
        self.assertEqual(a["domestic_bytes"], 20 * p.MIB)

    def test_cloud_delete_only_on_confirmed_graduation(self):
        d = relay.QuantifiedRelayDaemon.__new__(relay.QuantifiedRelayDaemon)
        h = "a" * 40
        a = dict(
            btih=h,
            name="r_123.torrent",
            remote_dir="/My Pack/123",
            verified_folder="/My Pack/123",
            machines=["remote"],
            ending="毕业",
            stable=1,
            webseed_registered=True,
        )
        d.active = {h: a}
        d.save = Mock()
        d.client = Mock()
        d.ledger = Mock()
        d.cool = Mock()
        d.client.return_value.torrents.return_value = {}
        with (
            patch.object(relay.config, "DELETE_REMOTE", True),
            patch.object(d, "record_archive"),
            patch.object(relay, "webseed_admin_post", return_value=(200, dict(ok=True))) as post,
            patch.object(relay, "append_retired_hash") as retire,
            patch.object(batch, "run"),
            patch.object(relay, "log"),
        ):
            with self.assertRaises(RuntimeError):
                d.finish(a)
            post.assert_not_called()
            a["ending"] = "放弃·没进展"
            d.finish(a)
            self.assertEqual([call.args[0] for call in post.call_args_list], ["/_admin/unregister"])
            retire.assert_not_called()
            d.cool.assert_called_once_with(h)
            d.active[h] = a
            a.update(ending="毕业", stable=2)
            d.finish(a)
            post.assert_any_call("/_admin/delete_remote", dict(remote_dir="/My Pack/123"))
            retire.assert_called_once()

    def test_ledger_update_one_row_per_run(self):
        d = relay.QuantifiedRelayDaemon.__new__(relay.QuantifiedRelayDaemon)
        d.save = Mock()
        d.daily = {}
        a = dict(
            btih="1" * 40,
            started_ts=1,
            name="r_1.torrent",
            remote_dir="/My Pack/1",
            machines=["remote"],
            download_mode=relay.MODE_B,
        )
        with (
            tempfile.TemporaryDirectory() as root,
            patch.object(relay, "log"),
            patch.multiple(
                relay,
                LEDGER_JSONL=Path(root) / "a.jsonl",
                LEDGER_MD=Path(root) / "a.md",
                HISTORY_MD=Path(root) / "b.md",
            ),
        ):
            d.account(a, 1000)
            d.account(a, 3000)
            d.ledger(a, "放弃·没人等")
            record = relay.json.loads(relay.LEDGER_JSONL.read_text())
            self.assertEqual(record["daily_pikpak_pulled_bytes"], 4000)
            self.assertEqual(record["pikpak_pulled_bytes"], 4000)
            self.assertIn("放弃·没人等", relay.LEDGER_MD.read_text())

    def test_actual_qbt_root(self):
        with (
            tempfile.TemporaryDirectory() as root,
            patch.object(batch.ps, "PIKPAK_DIR", Path(root)),
            patch.object(batch.ps, "DATA_DIR", Path(root) / "data"),
        ):
            h = "a" * 40
            dst = Path(root) / "data/123"
            src = Path(root) / "_staging" / h / "123/file"
            src.parent.mkdir(parents=True)
            src.write_bytes(b"abc")
            item = dict(index=2, size=3, name="123/file")
            with self.assertRaises(ValueError):
                batch.run("local", "link", h, [item], skip=[], content_root="/tmp/123")
            batch.run("local", "link", h, [item], skip=[], content_root=dst)
            self.assertEqual((dst / "file").read_bytes(), b"abc")
            self.assertFalse(src.exists())

    def test_candidate_union_and_source_blacklist(self):
        with tempfile.TemporaryDirectory() as root:
            p1 = Path(root) / "list.tsv"
            p2 = Path(root) / "triage.json"
            p1.write_text(
                "btih\tname\tnum_files\tsource\n"
                + "a" * 40
                + "\tr_1.torrent\t1000\tlibgen_rs_non_fic\n"
                + "b" * 40
                + "\tr_2.torrent\t9000\tmisc\n"
            )
            p2.write_text(
                relay.json.dumps(
                    {
                        "rows": [
                            dict(btih="a" * 40, name="r_1.torrent", source="libgen_li_non_fic", num_files=1000),
                            dict(btih="c" * 40, name="r_3.torrent", source="duxiu", num_files=7000),
                        ]
                    }
                )
            )
            with patch.multiple(relay, MANIFEST_TSV=p1, TRIAGE_CACHE=p2, TORRENTS_DIR=Path(root)):
                self.assertEqual(set(relay.candidates()), {"c" * 40})

    def test_ranking(self):
        def make(priority, v6, seeds, name, size):
            return dict(swarm=dict(priority=priority, cn6=v6, seeds=seeds), name=name, torrent_size_bytes=size)

        a = [
            make(True, 1, 4, "a", 3),
            make(False, 3, 4, "a", 3),
            make(False, 2, 1, "a", 3),
            make(False, 2, 2, "duxiu", 4),
            make(False, 2, 2, "a", 1),
            make(False, 2, 2, "a", 2),
        ]
        self.assertEqual(sorted(reversed(a), key=p.rank), a)

    def test_imported_folder_wins_over_numeric_alias(self):
        with tempfile.TemporaryDirectory() as root:
            tsv = Path(root) / "list.tsv"
            data = Path(root) / "triage.json"
            tsv.write_text(
                "btih\tname\tnum_files\tsource\n" + "a" * 40 + "\tr_3109000.torrent\t1000\tlibgen_rs_non_fic\n"
            )
            data.write_text(
                relay.json.dumps(
                    {
                        "rows": [
                            dict(btih="b" * 40, name="f_3109000.torrent", source="libgen_rs_fic", num_files=1000)
                        ]
                    }
                )
            )
            with patch.multiple(relay, MANIFEST_TSV=tsv, TRIAGE_CACHE=data, TORRENTS_DIR=Path(root)):
                self.assertEqual(set(relay.candidates()), {"a" * 40})

    def test_boundary_credit_and_independent_ip_hold(self):
        a = dict(torrent_size_bytes=1000, fast=True, window=15)
        p.initialize(a, {"local": {i: peer("2408::" + i, 0.7) for i in ("1", "2", "3")}}, 0)
        for t in range(10, 451, 10):
            both = ("1", "2") if t < 200 else ("2", "3")
            p.observe(a, {"local": {i: peer("2408::" + i, 1, 90) for i in both}}, t)
        self.assertEqual(a["online"], 2)
        self.assertEqual(a["stable"], 1)
        self.assertIsNone(p.verdict(a, 450))

    def test_remote_batch_pull_partial_account_once(self):
        d = relay.QuantifiedRelayDaemon.__new__(relay.QuantifiedRelayDaemon)
        d.client = Mock()
        d.account = Mock()
        d.save = Mock()
        key = ("b" * 40, "remote")
        a = dict(btih=key[0], ending="放弃·没进展")
        for pulled in (20, 20, 100):
            job = Mock()
            job.done.return_value = True
            job.result.return_value = dict(pulled=pulled, errors=["unavailable"] if pulled < 100 else [])
            d.jobs = {key: job}
            if pulled == 100:
                d.batch_step(a, "remote", [])
            else:
                with self.assertRaises(RuntimeError):
                    d.batch_step(a, "remote", [])
        self.assertEqual(sum(x.args[1] for x in d.account.call_args_list), 100)


class Leaders(unittest.TestCase):
    def test_screenshot_priority(self):
        peers = [
            peer("203.0.113.5", 0.432),
            peer("2409::1", 0.988),
            peer("2409::1", 0.988),
            peer("203.0.113.1", 1),
            peer("203.0.113.6", 0.988),
            peer("203.0.113.3", 0.994, client="PCDN"),
            peer("203.0.113.4", 0),
        ]
        top = p.leaders(peers)
        self.assertEqual([q["progress"] for q in top], [0.988, 0.988, 0.432])
        pa = [1] * 77 + [3] * 6391
        self.assertEqual(len(p.focus_pieces(top, pa, [0] * len(pa), 1)), 77)
        # Even a perfectly rare piece which we have is not a download target.
        self.assertEqual(len(p.focus_pieces(top, pa, [2] * 5 + [0] * 6463, 1)), 72)
        self.assertFalse(p.focus_pieces(top, [0] * 6468, [0] * 6468, 0))
        self.assertFalse(p.focus_pieces(top, pa, [0] * 6468, 0))

    def test_density_in_same_tier(self):
        fs = files(4)
        fs[0]["size"] = 180 * p.MIB
        fs[1]["size"] = 30 * p.MIB
        fs[2]["size"] = 1
        fs[3]["size"] = 10 * p.MIB
        sentinel, plans = p.make_plan(fs, [0, 0, 1, 1], False, {"local": 200 * p.MIB}, focus={0, 1})
        self.assertEqual(sentinel, 2)
        self.assertEqual([x["index"] for x in plans["local"]], [1, 3])

    def test_b2_migration_waits_for_committed_batch(self):
        d = relay.QuantifiedRelayDaemon.__new__(relay.QuantifiedRelayDaemon)
        a = dict(btih="h", batches={"remote": dict(phase="staged")}, download_mode=relay.MODE_B)
        d.enable_b2(a)
        self.assertEqual(a["download_mode"], relay.MODE_B)


class SharedLimit(unittest.TestCase):
    def test_staging_and_current_plan_share_one_cap(self):
        ts = {"other": dict(size=250 * p.GIB, total_size=250 * p.GIB, completed=250 * p.GIB)}
        free = p.capacity("local", ts, {}, set(), local_disk=(210 * p.GIB, 4 * p.GIB))[1]
        self.assertEqual(free, 2 * p.GIB)
        _, plan = p.make_plan(files(4), [1, 0, 0, 0], False, {"local": free})
        self.assertEqual(p.planned(plan["local"]), p.GIB)
        active = {"new": dict(machines=["local"], plans=plan)}
        self.assertEqual(p.local_charge(ts, active, 210 * p.GIB, 4 * p.GIB), p.LOCAL_LIMIT)
        self.assertEqual(p.capacity("local", ts, active, {}, local_disk=(210 * p.GIB, 4 * p.GIB))[1], 0)
        self.assertEqual(p.local_charge(ts, {}, 255 * p.GIB, p.GIB), p.LOCAL_LIMIT)
        self.assertEqual(p.MAX_PROBES, 4)

    def test_verified_piece_preserves_existing_bytes(self):
        import hashlib
        from relay_urgent import stage, sidecar, patch as merge

        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(batch.ps, "DATA_DIR", Path(tmp) / "data"),
            patch.object(batch.ps, "PIKPAK_DIR", Path(tmp) / "stage"),
        ):
            root = Path(tmp) / "data" / "123"
            root.mkdir(parents=True)
            dst = root / "file"
            dst.write_bytes(b"keep0000more")
            job = dict(
                index=1,
                name="123/file",
                size=12,
                offset=4,
                piece=1,
                length=4,
                digest=hashlib.sha1(b"good").hexdigest(),
            )
            h = "a" * 40
            stage(h).mkdir(parents=True)
            sidecar(h, job).write_bytes(b"fail")
            with self.assertRaises(ValueError):
                merge(h, root, [job], [job], [2, 0, 2])
            self.assertEqual(dst.read_bytes(), b"keep0000more")
            sidecar(h, job).write_bytes(b"good")
            self.assertEqual(merge(h, root, [job], [job], [2, 0, 2]), 1)
            self.assertEqual(dst.read_bytes(), b"keepgoodmore")
            self.assertEqual(merge(h, root, [job], [job], [2, 2, 2]), 0)


class PeerRules(unittest.TestCase):
    def test_pbh_progress_cheat_and_rewind(self):
        a = dict(torrent_size_bytes=10 * p.GIB, fast=True, window=15)
        frozen, rewind = "192.0.2.1", "192.0.2.2"
        p.initialize(a, {"local": {"a": peer(frozen, 0.40), "b": peer(rewind, 0.60)}}, 0)
        samples = {"local": {"a": peer(frozen, 0.40, 300 * p.MIB), "b": peer(rewind, 0.60, 80 * p.MIB)}}
        p.observe(a, samples, 10)
        self.assertIn("ratio-cheat", a["volunteers"][frozen]["cheater"])
        self.assertNotIn("cheater", a["volunteers"][rewind])
        self.assertEqual((a["live_real"], a["live_cn"]), (1, 1))
        relay.flow.buyers(a, samples, {"local": {}}, 10)
        self.assertEqual(set(a["buyers"]), {rewind})
        p.observe(a, {"local": {"new": peer(rewind, 0.55, 10 * p.MIB)}}, 20)
        self.assertIn("rewind", a["volunteers"][rewind]["cheater"])
        self.assertEqual((a["live_real"], a["live_cn"]), (0, 0))
        self.assertEqual(a["empty_since"], 20)

    def test_thresholds_and_near_completion(self):
        for sent, peak, progress, expected in [
            (64 * p.MIB - 1, 0.6, 0.55, None),
            (64 * p.MIB, 0.6, 0.575, None),
            (64 * p.MIB, 0.6, 0.574, "rewind"),
            (256 * p.MIB - 1, 0.5, 0.5, None),
            (256 * p.MIB, 0.5, 0.5, "ratio-cheat"),
            (256 * p.MIB, 0.5, 0.53125, None),  # 32 MiB gain + 32 MiB tolerance
            (256 * p.MIB, 0.995, 0.995, None),
            (256 * p.MIB, 0.5, 0.0, None),
        ]:
            with self.subTest(sent=sent, peak=peak, progress=progress):
                rec = dict(uploaded=sent, cheat_base_up=0, first_prog=peak, max_prog=peak)
                reason = p.progress_violation(rec, progress, p.GIB)
                self.assertEqual(reason and reason.split("(")[0], expected)

    def test_legacy_baseline_and_two_receiver_peak(self):
        ip = "192.0.2.3"
        rec = dict(first_prog=0.6, max_prog=0.6, uploaded=p.GIB)
        a = dict(torrent_size_bytes=10 * p.GIB, volunteers={ip: rec})
        p.initialize(a, {"local": {"one": peer(ip, 0.6)}}, 0)
        self.assertEqual(rec["cheat_base_up"], p.GIB)
        samples = {"local": {"one": peer(ip, 0.5, 128 * p.MIB)},
                   "remote": {"two": peer(ip, 0.62, 128 * p.MIB)}}
        p.observe(a, samples, 10)
        self.assertNotIn("cheater", rec)
        self.assertEqual(a["live_real"], 1)
        self.assertEqual(rec["uploaded"], p.GIB + 256 * p.MIB)

    def test_rewind_revokes_graduation_and_cannot_requalify(self):
        ip = "192.0.2.4"
        a = dict(torrent_size_bytes=p.GIB)
        p.initialize(a, {"local": {"one": peer(ip, 0.8)}}, 0)
        p.observe(a, {"local": {"one": peer(ip, 1, 128 * p.MIB)}}, 10)
        self.assertEqual(a["graduated_count"], 1)
        p.observe(a, {"local": {"one": peer(ip, 0.8, 128 * p.MIB)}}, 20)
        p.observe(a, {"local": {"one": peer(ip, 1, 256 * p.MIB)}}, 30)
        self.assertNotIn("graduated_ts", a["volunteers"][ip])
        self.assertEqual((a["online"], a["stable"], a["graduated_count"], a["graduated_ready"]), (0, 0, 0, 0))
        self.assertEqual(a["last_progress_ts"], 10)
        self.assertEqual(a["domestic_bytes"], 256 * p.MIB)

    def test_filter_and_optional_per_receiver_bans(self):
        d = relay.QuantifiedRelayDaemon.__new__(relay.QuantifiedRelayDaemon)
        d.local, d.remote = Mock(), Mock()
        d.remote.post_form.side_effect = [TimeoutError(), None]
        ip = "198.51.100.7"
        rec = dict(cheater="rewind")
        a = dict(btih="a" * 40, volunteers={ip: rec})
        good = peer("192.0.2.8", 0.4)
        samples = {"local": {ip + ":1": peer(ip, 0.5), ip + ":2": peer(ip, 0.5), "good": good},
                   "remote": {ip + ":3": peer(ip, 0.5)}}
        with patch.object(relay, "log") as log:
            with patch.object(relay.config, "BAN_CHEATING_PEERS", False):
                clean = d.filter_flagged_peers(a, samples, 10)
                self.assertEqual(clean, {"local": {"good": good}, "remote": {}})
                d.local.post_form.assert_not_called()
                d.remote.post_form.assert_not_called()
            with patch.object(relay.config, "BAN_CHEATING_PEERS", True):
                for t in (20, 30, 80, 90):
                    self.assertEqual(d.filter_flagged_peers(a, samples, t), clean)
            self.assertNotIn(ip, str(log.call_args_list))
        d.local.post_form.assert_called_once_with("/api/v2/transfer/banPeers", {"peers": f"{ip}:1|{ip}:2"})
        self.assertEqual(d.remote.post_form.call_count, 2)
        d.remote.post_form.assert_called_with("/api/v2/transfer/banPeers", {"peers": ip + ":3"})
        self.assertEqual(rec["banned_on"], {"local": 20, "remote": 80})
