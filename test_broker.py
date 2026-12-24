"""Tests for ClaimStore dual-cloud splitting, file-aware fair scheduling, and AIMD concurrency."""

import hashlib
import json
from pathlib import Path
import tempfile
import secrets
import threading
import time
import unittest
from unittest.mock import Mock, patch

import pikpak_auto_relay as relay
import relay_b2 as b2
import relay_baidu as bd
import relay_broker as broker
import relay_rolling as rolling
from relay_policy import MIB

H = "a" * 40
H2 = "b" * 40
LOCAL = "local"
REMOTE = "remote"
IP = "192.0.2.9"


def make_job(piece_idx, fname, size, offset, length):
    return dict(
        piece=piece_idx,
        length=length,
        digest=hashlib.sha1(f"p{piece_idx}".encode()).hexdigest(),
        parts=[dict(index=piece_idx, name=fname, size=size, offset=offset, length=length)],
    )


class BrokerAndConcurrency(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for p in (
            patch.object(bd.ps, "PIKPAK_DIR", self.root),
            patch.object(bd, "CONFIG", self.root / "openlist.json"),
            patch.object(relay, "PIKPAK_DIR", self.root),
        ):
            p.start()
            self.addCleanup(p.stop)

    def write_cfg(self, **extra):
        cfg = dict(
            enabled=True,
            username="reader",
            password=secrets.token_hex(),
            allowed_hashes=[H],
            **extra,
        )
        p = self.root / "openlist.json"
        p.write_text(json.dumps(cfg))
        p.chmod(0o600)
        return cfg

    def test_piece_broker_claim_conflict_release_and_ttl(self):
        now = [100.0]
        b = broker.ClaimStore(self.root / "claims.json", clock=lambda: now[0])
        self.assertTrue(b.claim(H, 10, "baidu_webdav", now=100.0))
        self.assertFalse(b.claim(H, 10, "pikpak", now=110.0))
        self.assertFalse(b.claim(H, 10, "baidu_webdav", now=120.0))
        self.assertEqual(b.claims[(H, 10)]["source"], "baidu_webdav")
        self.assertTrue(b.claim(H, 10, "pikpak", now=721.0))
        b.release(H, 10, source="baidu_webdav")
        self.assertIn((H, 10), b.claims)
        b.release(H, 10, source="pikpak")
        self.assertNotIn((H, 10), b.claims)
        # Claims survive restart; expired claims do not.
        self.assertTrue(b.claim(H, 20, "baidu_webdav", now=800.0))
        self.assertTrue(b.claim_book(H, "a" * 32, now=800.0))
        restored = broker.ClaimStore(self.root / "claims.json", clock=lambda: 900.0)
        self.assertIn((H, 20), restored.claims)
        self.assertIn((H, "a" * 32), restored.books)
        expired = broker.ClaimStore(self.root / "claims.json", clock=lambda: 2000.0)
        self.assertFalse(expired.claims)
        self.assertFalse(expired.books)

    def test_split_dual_cloud_utility_grouping_and_sprint_cutoff(self):
        # Book A (12 MiB): 2 of 3 pieces missing -> utility = 8/12 = 66.7% (>= 25% -> Baidu!)
        # Book B (20 MiB): only 1 of 5 pieces missing -> utility = 4/20 = 20% (< 25% -> PikPak!)
        # Book C (8 MiB): not on Baidu -> PikPak!
        md5_a = "a" * 32
        md5_b = "b" * 32
        md5_c = "c" * 32
        books = {md5_a: 12 * MIB, md5_b: 20 * MIB}
        jobs = [
            make_job(0, f"pack/{md5_b}", 20 * MIB, 0, 4 * MIB),
            make_job(1, f"pack/{md5_a}", 12 * MIB, 0, 4 * MIB),
            make_job(2, f"pack/{md5_c}", 8 * MIB, 0, 4 * MIB),
            make_job(3, f"pack/{md5_a}", 12 * MIB, 4 * MIB, 4 * MIB),
        ]
        bd_jobs, pp_jobs = broker.split_dual_cloud(
            jobs,
            books,
            exclusive_baidu=False,
            top_prog=0.60,
            bd_quota=100 * MIB,
            pp_quota=100 * MIB,
            task=dict(
                bd_remote_dir=bd.ROOT + H,
                book_dirs={md5_a: bd.ROOT + H, md5_b: bd.ROOT + H},
            ),
            states=[0, 0, 0, 0],
        )
        self.assertEqual([j["piece"] for j in bd_jobs], [1, 3])
        self.assertEqual([j["piece"] for j in pp_jobs], [0, 2])
        # Zero overlap between Baidu and PikPak pieces.
        self.assertFalse({j["piece"] for j in bd_jobs} & {j["piece"] for j in pp_jobs})
        # >= 95% final sprint routes everything to PikPak Range on hybrid tasks.
        bd_sprint, pp_sprint = broker.split_dual_cloud(
            jobs,
            books,
            exclusive_baidu=False,
            top_prog=0.96,
            bd_quota=100 * MIB,
            pp_quota=100 * MIB,
            task=dict(
                bd_remote_dir=bd.ROOT + H,
                book_dirs={md5_a: bd.ROOT + H, md5_b: bd.ROOT + H},
            ),
            states=[0, 0, 0, 0],
        )
        self.assertEqual(bd_sprint, [])
        self.assertEqual([j["piece"] for j in pp_sprint], [0, 1, 2, 3])

    def test_hybrid_shared_remaining_and_custom_folders_with_extensions(self):
        md5_a = hashlib.md5(b"book-a-payload", usedforsecurity=False).hexdigest()
        self.write_cfg(folders={H2: "/Baidu/authorized_pack"})
        # Reject unsafe paths
        with self.assertRaises(ValueError):
            bd._safe_baidu_path("/My Pack/escape")
        with self.assertRaises(ValueError):
            bd._safe_baidu_path("/Baidu/../secret")
        xml = (
            '<?xml version="1.0"?><multistatus xmlns="DAV:">'
            f"<response><href>/dav/Baidu/authorized_pack/{md5_a}.pdf</href>"
            f"<propstat><prop><getcontentlength>{len(b'book-a-payload')}</getcontentlength></prop>"
            "<status>HTTP/1.1 200 OK</status></propstat></response></multistatus>"
        )
        task = dict(btih=H2, name="r_999.torrent", remote_dir="/My Pack/999")
        files = [dict(index=0, name=f"999/{md5_a}", size=len(b"book-a-payload"))]
        with patch.object(bd, "direct") as direct:
            resp = Mock(status=207)
            resp.__enter__ = Mock(return_value=resp)
            resp.__exit__ = Mock(return_value=False)
            resp.read.return_value = xml.encode()
            direct.return_value.open.return_value = resp
            self.assertTrue(bd.attach_books(task, files, now=1000.0))
        self.assertEqual(task["bd_remote_dir"], "/Baidu/authorized_pack")
        self.assertEqual(task["books"], {md5_a: len(b"book-a-payload")})
        self.assertEqual(task["book_files"], {md5_a: f"{md5_a}.pdf"})
        # Per-order reservation split in b2.shared_remaining: Baidu orders never charge PikPak 4TB cap.
        bank = {}
        o_bd = rolling.enqueue(
            bank, [dict(piece=0, length=4 * MIB, book_limit=16 * MIB)], [IP], False
        )[0]
        o_bd["cloud_source"] = bd.SOURCE
        rolling.enqueue(bank, [dict(piece=1, length=4 * MIB)], [IP], False)
        task["hot_orders"] = {REMOTE: bank}
        self.assertEqual(b2.shared_remaining({}, {H2: task}), b2.ACCOUNT_CAP - 4 * MIB)

    def test_file_aware_priority_scheduler_and_aimd(self):
        pool = rolling.Dispatcher(Mock())
        self.addCleanup(pool.dav.shutdown)
        self.addCleanup(pool.cache_pool.shutdown)
        self.addCleanup(pool.feeders.shutdown)
        self.addCleanup(pool.books.shutdown)
        pool.per_file_limit = 2

        cli = Mock(label=LOCAL)
        cli.get_json.return_value = [0] * 10
        cli.peers.return_value = {}
        pool.authorize((H, LOCAL), range(10), time.time())

        started_a = []
        started_b = threading.Event()
        release = threading.Event()
        lock = threading.Lock()

        def fake_fetch(job, *args):
            name = job["parts"][0]["name"]
            if name == "pack/fileA":
                with lock:
                    started_a.append(job["piece"])
                release.wait(3)
            else:
                started_b.set()
                release.wait(3)

        def fake_feed(c, h, raw, jobs, *args, **kwargs):
            ids = [j["piece"] for j in jobs]
            return rolling.hot.FeedResult(ids, ids)

        jobs = [make_job(i, "pack/fileA", 20 * MIB, i * MIB, MIB) for i in range(4)] + [
            make_job(4, "pack/fileB", 20 * MIB, 0, MIB)
        ]
        orders = rolling.enqueue({}, jobs, [IP], False)
        with (
            patch.object(rolling.delivery, "fetch_piece", side_effect=fake_fetch),
            patch.object(rolling.hot, "feed", side_effect=fake_feed),
        ):
            futs = [pool.submit(cli, H, o, "auth", "/My Pack/1", b"", 1) for o in orders]
            try:
                # fileB (index 4) MUST start immediately alongside 2 workers of fileA, NOT wait behind fileA's 3rd/4th piece!
                self.assertTrue(started_b.wait(2))
                time.sleep(0.05)
                with lock:
                    self.assertEqual(len(started_a), 2)
            finally:
                release.set()
            results = [f.result(3) for f in futs]
        self.assertTrue(all(r["status"] == "verified" for r in results))

        # Test AIMD backoff on 429 and ramp-up after clean downloads.
        pool.target_workers = 32
        msg = pool._record_aimd_locked("failed", {"http": {"429": 1}}, "HTTP 429", 100.0)
        self.assertIn("AIMD-BACKOFF", msg)
        self.assertEqual(pool.target_workers, 20)
        # During 90s hold, clean verified downloads do not ramp up prematurely.
        for k in range(15):
            self.assertIsNone(
                pool._record_aimd_locked("verified", {"read_bytes": 4 * MIB}, "", 150.0 + k)
            )
        self.assertEqual(pool.target_workers, 20)
        # Once past ramp_after (190.0), clean streak ramps +2.
        msg_up = pool._record_aimd_locked("verified", {"read_bytes": 4 * MIB}, "", 200.0)
        self.assertIn("AIMD-RAMP", msg_up)
        self.assertEqual(pool.target_workers, 22)

    def test_hybrid_dual_cloud_simultaneous_flow_and_split_ledgers(self):
        md5_bd = hashlib.md5(b"bd-book" * 4096, usedforsecurity=False).hexdigest()
        md5_pp = hashlib.md5(b"pp-book" * 4096, usedforsecurity=False).hexdigest()
        self.write_cfg(folders={H2: "/Baidu/hybrid_pack"})
        d = relay.QuantifiedRelayDaemon.__new__(relay.QuantifiedRelayDaemon)
        d.jobs = {}
        d.state = {"retention_hold": False, "daily_pikpak_pulled_bytes": {}}
        d.daily = d.state["daily_pikpak_pulled_bytes"]
        d.save = Mock()
        d.ledger = Mock()
        d.downlink_room = Mock(return_value=10**10)
        d.capacity = Mock(return_value=(1, 10**10))
        d.dispatcher = Mock()
        d.dispatcher.broker = broker.ClaimStore(self.root / "hybrid_claims.json")
        cli = Mock(label=REMOTE)
        d.client = Mock(return_value=cli)
        # Book bd (8 MiB): pieces 1 & 2 missing (utility 100% -> Baidu)
        # Book pp (20 MiB): only piece 0 missing (utility 20% -> PikPak)
        cli.files.return_value = [
            dict(index=0, name=f"pack/{md5_pp}", size=20 * MIB, priority=1),
            dict(index=1, name=f"pack/{md5_bd}", size=8 * MIB, priority=1),
        ]
        cli.piece_size.return_value = 4 * MIB
        cli.piece_availability.return_value = [1, 1, 1] + [5] * 7
        cli.get_json.side_effect = lambda url: (
            {"listen_port": 1234} if "preferences" in url else [0, 0, 0] + [2] * 7
        )
        t = dict(state="downloading", pieces_num=10, num_seeds=1)
        now = time.time()
        a = dict(
            btih=H2,
            name="r_hybrid.torrent",
            machines=[REMOTE],
            hot_orders={},
            plans={REMOTE: [dict(index=0), dict(index=1)]},
            buyers={IP: dict(kind="active", span=40, progress=0.60, velocity=0, ext_velocity=0)},
            volunteers={IP: dict(uploaded=0)},
            flows={REMOTE: dict(eta=1.0, debt=0)},
            online=0,
            torrent_size_bytes=40 * MIB,
            remote_dir="/My Pack/hybrid",
            verified_folder="/My Pack/hybrid",
            bd_remote_dir="/Baidu/hybrid_pack",
            bd_probe_after=now + 600,
            books={md5_bd: 8 * MIB, md5_pp: 20 * MIB},
            book_indexes=[0, 1],
            book_dirs={md5_bd: "/Baidu/hybrid_pack", md5_pp: "/Baidu/hybrid_pack"},
            sentinel_idx=99,
        )
        job_map = {
            0: make_job(0, f"pack/{md5_pp}", 20 * MIB, 0, 4 * MIB),
            1: make_job(1, f"pack/{md5_bd}", 8 * MIB, 0, 4 * MIB),
            2: make_job(2, f"pack/{md5_bd}", 8 * MIB, 4 * MIB, 4 * MIB),
        }
        for idx, j in job_map.items():
            j["parts"][0]["index"] = 0 if idx == 0 else 1
        with (
            patch.object(relay, "log"),
            patch.object(relay, "check_folder"),
            patch.object(relay, "dav_auth", return_value="Basic pp"),
            patch.object(b2, "metadata"),
            patch.object(b2, "piece_job", side_effect=lambda ti, fs, i, s: job_map.get(i)),
        ):
            d.flow_step(
                a,
                REMOTE,
                {"p": dict(ip=IP, uploaded=0, progress=0.60, client="qBittorrent")},
                t,
                now,
            )
        # Verify simultaneous dispatch: pieces 1 & 2 went to Baidu WebDAV, piece 0 went to PikPak!
        entries = list(a["hot_orders"][REMOTE]["entries"].values())
        bd_pieces = sorted(o["job"]["piece"] for o in entries if o.get("cloud_source") == bd.SOURCE)
        pp_pieces = sorted(o["job"]["piece"] for o in entries if o.get("cloud_source") != bd.SOURCE)
        self.assertEqual(bd_pieces, [1, 2])
        self.assertEqual(pp_pieces, [0])
        self.assertEqual(d.dispatcher.broker.claims[(H2, 0)]["source"], "pikpak")
        self.assertEqual(d.dispatcher.broker.claims[(H2, 1)]["source"], bd.SOURCE)
        self.assertEqual(d.dispatcher.broker.claims[(H2, 2)]["source"], bd.SOURCE)
        # Simulate completion: Baidu reads 8 MiB on piece 1 + 0 (cache hit) on piece 2; PikPak reads 4 MiB on piece 0.
        from concurrent.futures import Future

        for token, order in list(a["hot_orders"][REMOTE]["entries"].items()):
            f = Future()
            p_idx = order["job"]["piece"]
            read_b = 4 * MIB if p_idx == 0 else (8 * MIB if p_idx == 1 else 0)
            f.set_result(
                dict(
                    network=dict(read_bytes=read_b, uncertain_bytes=0),
                    status="verified",
                    served=True,
                    accepted=True,
                    ts=now,
                    baseline={},
                )
            )
            d.jobs[H2, REMOTE, token] = f
        with patch.object(relay, "log"):
            d.collect_hot(a, REMOTE)
        self.assertEqual(a.get("pulled_bytes"), 4 * MIB)
        self.assertEqual(a.get("baidu_pulled_bytes"), 8 * MIB)
        for source, expected in (("pikpak", 4 * MIB), ("baidu", 8 * MIB)):
            self.assertEqual(a[source + "_useful_bytes"], expected)
            self.assertEqual(sum(d.state["daily_" + source + "_useful_bytes"].values()), expected)
        self.assertNotIn((H2, 0), d.dispatcher.broker.claims)
        self.assertNotIn((H2, 1), d.dispatcher.broker.claims)
        self.assertNotIn((H2, 2), d.dispatcher.broker.claims)

    def test_same_rarity_baidu_tiebreak_bubbles_baidu_pieces_into_window(self):
        # 60 equal-rarity (pa=0) missing pieces; only pieces 58 & 59 are in an attached Baidu book.
        # Even with a small count window, Baidu-backed pieces at the same rarity must enter `jobs`
        # instead of staying buried behind pieces 0..57.
        md5_bd = hashlib.md5(b"tiebreak-bd" * 4096, usedforsecurity=False).hexdigest()
        md5_pp = hashlib.md5(b"tiebreak-pp" * 4096, usedforsecurity=False).hexdigest()
        self.write_cfg(folders={H2: "/Baidu/hybrid_pack"})
        d = relay.QuantifiedRelayDaemon.__new__(relay.QuantifiedRelayDaemon)
        d.jobs = {}
        d.state = {"retention_hold": False, "daily_pikpak_pulled_bytes": {}}
        d.daily = d.state["daily_pikpak_pulled_bytes"]
        d.save = Mock()
        d.ledger = Mock()
        d.downlink_room = Mock(return_value=10**10)
        d.capacity = Mock(return_value=(1, 10**10))
        d.dispatcher = Mock()
        d.dispatcher.broker = broker.ClaimStore(self.root / "tiebreak_claims.json")
        cli = Mock(label=REMOTE)
        d.client = Mock(return_value=cli)
        cli.files.return_value = [
            dict(index=0, name=f"pack/{md5_pp}", size=232 * MIB, priority=1, piece_range=[0, 57]),
            dict(index=1, name=f"pack/{md5_bd}", size=8 * MIB, priority=1, piece_range=[58, 59]),
        ]
        cli.piece_size.return_value = 4 * MIB
        cli.piece_availability.return_value = [0] * 60 + [5] * 5
        cli.get_json.side_effect = lambda url: (
            {"listen_port": 1234} if "preferences" in url else [0] * 60 + [2] * 5
        )
        t = dict(state="downloading", pieces_num=65, num_seeds=1)
        now = time.time()
        a = dict(
            btih=H2,
            name="r_tiebreak.torrent",
            machines=[REMOTE],
            hot_orders={},
            plans={REMOTE: [dict(index=0), dict(index=1)]},
            buyers={IP: dict(kind="active", span=40, progress=0.05, velocity=0, ext_velocity=0)},
            volunteers={IP: dict(uploaded=0)},
            flows={REMOTE: dict(eta=1.0, debt=0)},
            online=0,
            torrent_size_bytes=240 * MIB,
            remote_dir="/My Pack/tiebreak",
            verified_folder="/My Pack/tiebreak",
            bd_remote_dir="/Baidu/hybrid_pack",
            bd_probe_after=now + 600,
            books={md5_bd: 8 * MIB},
            book_indexes=[1],
            book_dirs={md5_bd: "/Baidu/hybrid_pack"},
            sentinel_idx=99,
        )

        def mk(ti, fs, i, s):
            if i in (58, 59):
                j = make_job(i, f"pack/{md5_bd}", 8 * MIB, (i - 58) * 4 * MIB, 4 * MIB)
                j["parts"][0]["index"] = 1
                return j
            j = make_job(i, f"pack/{md5_pp}", 232 * MIB, i * 4 * MIB, 4 * MIB)
            j["parts"][0]["index"] = 0
            return j

        with (
            patch.object(relay, "log"),
            patch.object(relay, "check_folder"),
            patch.object(relay, "dav_auth", return_value="Basic pp"),
            patch.object(b2, "metadata"),
            patch.object(b2, "piece_job", side_effect=mk),
        ):
            d.flow_step(
                a,
                REMOTE,
                {"p": dict(ip=IP, uploaded=0, progress=0.05, client="qBittorrent")},
                t,
                now,
            )
        entries = list(a["hot_orders"][REMOTE]["entries"].values())
        bd_pieces = sorted(o["job"]["piece"] for o in entries if o.get("cloud_source") == bd.SOURCE)
        self.assertEqual(bd_pieces, [58, 59])


if __name__ == "__main__":
    unittest.main()
