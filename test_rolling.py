from concurrent.futures import Future
from pathlib import Path
import tempfile
import threading
import time
from unittest import TestCase
from unittest.mock import Mock, patch

import pikpak_auto_relay as daemon
import relay_rolling as roll
import relay_b2 as b2
from relay_policy import MIB

H = "a" * 40
IP = "192.0.2.7"


def peer(n):
    return {"p": dict(ip=IP, uploaded=n, progress=0.88, client="qBittorrent")}


def orders(n, bank):
    return roll.enqueue(
        bank, [dict(piece=i, length=4 * MIB) for i in range(n)], [IP], False
    )


class Rolling(TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        d = patch.object(roll.ps, "PIKPAK_DIR", Path(tmp.name))
        d.start()
        self.addCleanup(d.stop)
        self.pool = roll.Dispatcher(Mock())
        self.addCleanup(self.pool.feeders.shutdown)
        self.addCleanup(self.pool.dav.shutdown)
        self.clients = [Mock(label=m) for m in ("local", "remote")]
        for cli in self.clients:
            cli.get_json.return_value = [0] * 10
            cli.peers.return_value = peer(0)
            self.pool.authorize((H, cli.label), range(10), time.time())

    def test_refill_while_other_downloads_and_bt_are_still_busy(self):
        n_workers = roll.flow.MAX_REQUESTS
        ready = [threading.Event() for _ in range(n_workers + 3)]
        release = [threading.Event() for _ in ready]
        feeding = threading.Event()
        allow_feed = threading.Event()

        def download(job, *args):
            i = job["piece"]
            ready[i].set()
            release[i].wait(4)

        def serve(cli, h, raw, jobs, *args, **kwargs):
            feeding.set()
            allow_feed.wait(4)
            ids = [j["piece"] for j in jobs]
            return roll.hot.FeedResult(ids, ids)

        for cli in self.clients:
            cli.get_json.return_value = [0] * (n_workers + 4)
            self.pool.authorize((H, cli.label), range(n_workers + 4), time.time())

        with (
            patch.object(roll.delivery, "fetch_piece", side_effect=download),
            patch.object(roll.hot, "feed", side_effect=serve),
        ):
            futures = [
                self.pool.submit(self.clients[i % 2], H, o, None, None, b"", 1)
                for i, o in enumerate(orders(n_workers + 3, {}))
            ]
            try:
                for x in ready[:n_workers]:
                    self.assertTrue(x.wait(2))
                self.assertFalse(ready[n_workers].is_set())
                self.assertEqual(self.pool.busy, n_workers)
                release[1].set()
                self.assertTrue(feeding.wait(2))
                self.assertTrue(ready[n_workers].wait(2))
                self.assertFalse(futures[1].done())
                self.assertFalse(futures[0].done())
                self.assertEqual(self.pool.busy, n_workers)
                # Ensure the last queued item (index n_workers + 2) targets local when cancelled
                drop_label = self.clients[(n_workers + 2) % 2].label
                self.pool.authorize((H, drop_label), [], time.time())
                release[2].set()
                self.assertTrue(ready[n_workers + 1].wait(2))
                release[3].set()
                self.assertFalse(ready[n_workers + 2].is_set())
                self.assertEqual(futures[n_workers + 2].result(2)["status"], "skipped")
            finally:
                for ev in release:
                    ev.set()
                allow_feed.set()
            self.assertEqual(sum(bool(f.result(3).get("served")) for f in futures), n_workers + 2)

    def test_already_requested_and_expired_grant_skip_without_dav(self):
        cli = self.clients[0]
        o = orders(1, {})[0]
        with patch.object(roll.delivery, "fetch_piece") as request:
            for v in (1, 2, 0):
                cli.get_json.return_value = [v]
                if not v:
                    self.pool.authorize((H, cli.label), [0], time.time() - 500)
                self.assertEqual(
                    self.pool.submit(cli, H, o, None, None, b"", 1).result(2)["status"],
                    "skipped",
                )
            request.assert_not_called()

    def test_late_piece_does_not_block_accounting_or_duplicate_credit(self):
        d = daemon.QuantifiedRelayDaemon.__new__(daemon.QuantifiedRelayDaemon)
        d.state = {}
        d.jobs = {}
        d.account = Mock()
        d.save = Mock()
        bank = {}
        entry = orders(2, bank)
        a = dict(btih=H, hot_orders={"remote": bank}, flows={"remote": {}})
        futures = []
        for o in entry:
            f = Future()
            d.jobs[H, "remote", o["batch_id"]] = f
            futures.append(f)
        with patch.object(daemon, "log"):
            for index in (1, 0):
                futures[index].set_result(
                    dict(
                        network=dict(read_bytes=4 * MIB, uncertain_bytes=0),
                        status="verified",
                        served=True,
                        accepted=True,
                        ts=time.time(),
                        baseline={"p": (IP, 0)},
                    )
                )
                d.collect_hot(a, "remote")
                d.collect_hot(a, "remote")
                self.assertEqual(bank["limit"], index * 4 * MIB)
                self.assertEqual(bank["reserve"], index * 9 * MIB)
                self.assertEqual(
                    b2.shared_remaining({}, {H: a}), b2.ACCOUNT_CAP - index * 4 * MIB
                )
                roll.uptake(a["flows"]["remote"], peer(3 * MIB), time.time())
        self.assertEqual(a["reintroduced_ids"], [0, 1])
        self.assertEqual(d.account.call_count, 2)
        self.assertEqual(a["flows"]["remote"]["debt"], 5 * MIB)
        self.assertAlmostEqual(a["flows"]["remote"]["eta"], 3 / 8)
        self.assertFalse(a["hot_orders"])
        self.assertFalse(d.jobs)

    def test_restart_conserves_each_meter_and_releases_unused_slots(self):
        d = daemon.QuantifiedRelayDaemon.__new__(daemon.QuantifiedRelayDaemon)
        d.state = {}
        d.jobs = {}
        d.account = Mock()
        d.save = Mock()
        bank = {}
        entry = orders(4, bank)
        a = dict(btih=H, hot_orders={"remote": bank}, flows={"remote": {}})
        for o in entry[:2]:
            meter = roll.delivery.meter_for(H, "remote", o)
            meter.pulled = MIB
            meter.pending = MIB
            meter.save()
        with patch.object(daemon, "log"):
            d.collect_hot(a, "remote")
            d.collect_hot(a, "remote")
        self.assertEqual(a["flows"]["remote"]["debt"], 4 * MIB)
        self.assertEqual(d.state["uncertain_downlink_bytes"], 2 * MIB)
        d.account.assert_called_once_with(a, 2 * MIB)
        self.assertFalse(a["hot_orders"])

    def test_controller_reserves_once_and_revokes_on_recovery(self):
        d = daemon.QuantifiedRelayDaemon.__new__(daemon.QuantifiedRelayDaemon)
        d.jobs = {}
        d.state = {"retention_hold": False}
        d.save = Mock()
        d.downlink_room = Mock(return_value=10**10)
        d.capacity = Mock(return_value=(1, 10**10))
        d.dispatcher = Mock()
        cli = self.clients[0]
        d.client = Mock(return_value=cli)
        cli.get_json.side_effect = lambda url: (
            {"listen_port": 1234} if "preferences" in url else [0] * 100
        )
        cli.files.return_value = [dict(index=0, priority=1)]
        cli.piece_size.return_value = 4 * MIB
        cli.piece_availability.return_value = [3] * 12 + [4] * 88
        t = dict(state="downloading", pieces_num=100, num_seeds=3)
        a = dict(
            btih=H,
            hot_orders={},
            plans={"local": [dict(index=0)]},
            buyers={IP: dict(kind="active", span=40, progress=0.70, velocity=0, ext_velocity=0)},
            flows={"local": dict(eta=2, debt=4 * MIB)},
            online=0,
            torrent_size_bytes=400 * MIB,
            remote_dir="test",
            verified_folder="test",
            sentinel_idx=1,
        )
        now = time.time()
        with (
            patch.object(daemon, "log"),
            patch.object(daemon, "check_folder"),
            patch.object(daemon, "dav_auth"),
            patch.object(b2, "metadata"),
            patch.object(
                b2,
                "piece_job",
                side_effect=lambda ti, fs, i, s: dict(
                    piece=i, length=4 * MIB, parts=[dict(index=0)]
                ),
            ),
        ):
            d.flow_step(a, "local", peer(0), t, now)
            bank = a["hot_orders"]["local"]
            # All 12 rarest pieces (avail=3 < full_count=4) queued in one fast producer sweep!
            self.assertEqual(bank["limit"], 48 * MIB)
            self.assertEqual(len(bank["entries"]), 12)
            self.assertEqual(d.dispatcher.submit.call_count, 12)
            a["buyers"][IP]["ext_velocity"] = 0.005
            d.flow_step(a, "local", peer(0), t, now + 10)
            self.assertEqual(d.dispatcher.authorize.call_args.args[1], ())
            self.assertEqual(d.dispatcher.submit.call_count, 12)

    def test_staggered_wave_costs_never_decay_eta_to_zero(self):
        bank = {}
        entry = orders(2, bank)
        a = dict(btih=H, hot_orders={"remote": bank}, flows={"remote": {}})
        # Piece 0 served at t=100, eaten at t=110 (6 MiB); trailing piece 1 served at t=126.
        roll.settle(
            a,
            "remote",
            entry[0],
            dict(
                network=dict(read_bytes=4 * MIB, uncertain_bytes=0),
                status="verified",
                served=True,
                accepted=True,
                ts=100.0,
                baseline={"p": (IP, 0)},
            ),
            100.0,
        )
        roll.uptake(a["flows"]["remote"], peer(6 * MIB), 110.0)
        roll.settle(
            a,
            "remote",
            entry[1],
            dict(
                network=dict(read_bytes=4 * MIB, uncertain_bytes=0),
                status="verified",
                served=True,
                accepted=True,
                ts=125.0,
                baseline={"p": (IP, 6 * MIB)},
            ),
            126.0,
        )
        # At t=175 (>60s after return at 110, <60s after trailing cost at 126) and t=210:
        for ts in (175.0, 210.0):
            roll.uptake(a["flows"]["remote"], peer(6 * MIB), ts)
            self.assertAlmostEqual(a["flows"]["remote"]["eta"], 0.75)
