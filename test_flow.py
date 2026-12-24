from unittest import TestCase
from unittest.mock import Mock, patch

import relay_flow as flow
import relay_delivery as delivery
import relay_b2 as b2
import relay_policy as policy
import pikpak_auto_relay as daemon
from relay_policy import MIB


def peer(ip="192.0.2.1", progress=0.88, **kw):
    return dict(ip=ip, progress=progress, client="qBittorrent", **kw)


class Control(TestCase):
    def test_rarest_regions_ranked_immediately_at_88(self):
        history = []
        rows = {}
        peers = [peer(f"192.0.2.{i}") for i in range(1, 5)]
        for t in range(0, 31, 10):
            obs = flow.observe_swarm(
                history, t, peers, 3, [3, 3, 3, 4, 5] + [7] * 95
            )
            for p in peers:
                flow.update_peer(
                    rows.setdefault(p["ip"], {}), t, p["progress"], 0, False, 100 * MIB
                )
        self.assertEqual(obs["common"], {0, 1, 2})
        # Pieces 0..2 (avail=3, universal holes) come first, then 3 (avail=4), 4 (avail=5); avail=7 (held by all) excluded
        self.assertEqual(obs["ordered"], [0, 1, 2, 3, 4])
        self.assertEqual(obs["missing"], 0)
        cluster, v, eta = flow.ceiling(rows, obs["live"], 100)
        self.assertEqual(len(cluster), 4)
        self.assertAlmostEqual(v, 0)
        self.assertIsNone(eta)
        self.assertEqual(
            flow.decision({}, cluster, eta, 60, 4 * MIB)[0], flow.PILOT // (4 * MIB)
        )
        self.assertIsNone(flow.observe_swarm(history, 70, [], 3, [3] * 100))
        self.assertFalse(history)

    def test_slow_and_high_progress_fed_while_blazing_external_bt_defers(self):
        # Moderate progress (70%) with slow external BT -> feed immediately; blazing external BT (<300s ETA) -> defer
        for rate, want in [(2 / 7000 / 30, True), (0.002, False)]:
            rows = {"one": {}, "two": {}}
            for t in (0, 12, 24, 36, 48, 60):
                flow.update_peer(rows["one"], t, 0.70 + t * rate, 0, False, 20000 * MIB)
                flow.update_peer(
                    rows["two"], t, 0.12 + 0.003 * t, 0, False, 20000 * MIB
                )
            group, v, eta = flow.ceiling(rows, rows, 7000)
            self.assertAlmostEqual(v, rate)
            self.assertEqual(group, ["one"])
            self.assertEqual(bool(flow.decision({}, group, eta, 60, 4 * MIB)[0]), want)
        # Near-finish (>=85%) leader never pauses PikPak even if moving, and our own upload does not count as external BT
        near = {"top": {}}
        for t in (0, 10, 20, 30):
            # Progress increases solely due to our own upload
            our_up = t * 2 * MIB
            flow.update_peer(near["top"], t, 0.90 + our_up / (1000 * MIB), our_up, True, 1000 * MIB)
        group, ext_v, eta = flow.ceiling(near, near, 1000)
        self.assertEqual(group, ["top"])
        self.assertAlmostEqual(ext_v, 0.0)
        self.assertIsNone(eta)
        self.assertGreater(flow.decision({}, group, eta, 30, 4 * MIB)[0], 0)

    def test_only_continuous_supply_is_assessed(self):
        v = {}
        for t in range(0, 251, 10):
            flow.update_peer(v, t, 0.437, t * 5000, t >= 130, 20000 * MIB)
            self.assertEqual(v["kind"] == "slow", t >= 220)
        self.assertEqual(v["slow_seconds"], 120)
        flow.update_peer(v, 260, 0.44, 30 * MIB, True, 20000 * MIB)
        self.assertEqual(v["kind"], "active")
        flow.update_peer(v, 270, 0.45, 30 * MIB, False, 20000 * MIB)
        self.assertEqual(v["eligible_seconds"], 0)
        self.assertEqual(v["slow_seconds"], 0)

    def test_auto_lifecycle_verdicts_and_disconnect_safe_graduation(self):
        self.assertEqual(flow.verdict(dict(empty_since=0), 600), "放弃·没人等")
        self.assertIsNone(flow.verdict(dict(no_cn_since=0, domestic_speed=0), 600))
        self.assertIsNone(flow.verdict(dict(all_slow=True), 10000))
        self.assertEqual(flow.verdict(dict(graduated_ready=2), 1000), "毕业")
        self.assertIsNone(flow.verdict(dict(graduated_count=2, graduated_ready=1, empty_since=0), 1000))
        # Disconnect-safe graduation in policy.observe: 2 peers hit 100%, then libtorrent closes seed sockets
        a = dict(fast=True, torrent_size_bytes=1000 * MIB, window=15)
        init = {"remote": {"1": dict(ip="2409::1", progress=0.88, country_code="CN", uploaded=0, client="qBittorrent"),
                       "2": dict(ip="2409::2", progress=0.88, country_code="CN", uploaded=0, client="qBittorrent")}}
        policy.initialize(a, init, 0)
        done = {"remote": {"1": dict(ip="2409::1", progress=1.0, country_code="CN", uploaded=130 * MIB, client="qBittorrent"),
                       "2": dict(ip="2409::2", progress=1.0, country_code="CN", uploaded=130 * MIB, client="qBittorrent")}}
        policy.observe(a, done, 20)
        self.assertEqual(a["graduated_count"], 2)
        self.assertEqual(a["graduated_ready"], 0)
        # Seed sockets disconnect at t=30; after 300s (t=320) graduation completes cleanly
        policy.observe(a, {"remote": {}}, 30)
        self.assertIsNone(flow.verdict(a, 319))
        policy.observe(a, {"remote": {}}, 320)
        self.assertEqual(a["graduated_ready"], 2)
        self.assertEqual(flow.verdict(a, 320), "毕业")

    def test_eta_debt_and_buffer_cap(self):
        s = {}
        r = {"x": dict(uploaded=100 * MIB), "other": dict(uploaded=0)}
        flow.report_delivery(s, 10, 16 * MIB, 16 * MIB, ["x"], r)
        r["other"]["uploaded"] = 99 * MIB
        flow.feedback(s, r, 20)
        self.assertEqual(s["eta"], 0)
        # Below NO_UPTAKE_DEBT_FLOOR, producer keeps supplying without premature pause
        self.assertEqual(flow.decision(s, ["x"], None, 20, 4 * MIB)[0], 16)
        r["x"]["uploaded"] += 20 * MIB
        flow.feedback(s, r, 25)
        self.assertEqual(s["debt"], 0)
        self.assertEqual(s["eta"], 1.25)
        self.assertEqual(flow.decision(s, ["x"], None, 25, 4 * MIB)[0], 24)
        # Blazing external BT (eta=120s <= 300s) defers DAV
        self.assertEqual(flow.decision(s, ["x"], 120, 25, 4 * MIB)[0], 0)

    def test_batch_sizes_respect_buffer_limit(self):
        for eta, piece_mib, debt_mib, expected in (
            (0.2, 4, 0, 16),
            (1.0, 4, 0, 24),
            (4.0, 4, 508, 1),
            (4.0, 4, 512, 0),
            (2.0, 8, 0, 12),
            (0.2, 16, 0, min(flow.MAX_REQUESTS, 8)),
        ):
            state = dict(
                eta=eta, debt=debt_mib * MIB, last_injected=4 * MIB, feedback_ts=10
            )
            self.assertEqual(
                flow.decision(state, ["x"], None, 60, piece_mib * MIB)[0], expected
            )

    def test_verified_does_not_mean_served(self):
        a = dict(flows={"remote": {}}, volunteers={})
        order = dict(jobs=[dict(piece=i, length=4 * MIB) for i in range(3)], leaders=[])
        result = dict(
            network={"read_bytes": 12 * MIB, "uncertain_bytes": 0},
            accepted=[0, 1],
            served=[1],
            verified=[0, 1, 2],
            baseline={},
            ts=100,
        )
        delivery.settle(a, "remote", order, result, 110)
        self.assertEqual(a["reintroduced_ids"], [1])
        self.assertEqual(a["flows"]["remote"]["last_injected"], 4 * MIB)

    def test_remote_delivery_counts_towards_local_and_shared_caps(self):
        active = {
            "h": dict(machines=["remote"], hot_orders={"remote": dict(limit=10, reserve=30)})
        }
        self.assertEqual(policy.local_charge({}, active), 30)
        self.assertEqual(
            policy.capacity("local", {}, active, {})[1], policy.LOCAL_LIMIT - 30
        )
        self.assertEqual(b2.shared_remaining({}, active), b2.ACCOUNT_CAP - 10)

    def test_crash_reconciliation_only_once(self):
        d = daemon.QuantifiedRelayDaemon.__new__(daemon.QuantifiedRelayDaemon)
        d.jobs = {}
        d.state = {}
        d.save = Mock()
        d.account = Mock()
        a = dict(
            btih="a" * 40,
            flows={"remote": {}},
            volunteers={},
            hot_orders={"remote": dict(batch_id="b" * 32, jobs=[], leaders=[])},
        )
        with (
            patch.object(
                delivery, "meter_for", return_value=Mock(pulled=32, uncertain=8)
            ),
            patch.object(delivery, "folder"),
            patch.object(daemon, "log"),
        ):
            d.collect_hot(a, "remote")
            d.collect_hot(a, "remote")
        self.assertEqual(d.state["uncertain_downlink_bytes"], 8)
        d.account.assert_called_once_with(a, 32)
        self.assertFalse(a["hot_orders"])
        self.assertEqual(a["flows"]["remote"]["debt"], 40)

    def test_hot_mode_does_not_run_legacy_worker(self):
        d = daemon.QuantifiedRelayDaemon.__new__(daemon.QuantifiedRelayDaemon)
        d.jobs = {}
        d.transfer = Mock()
        d.owned = Mock(return_value=dict(state="downloading"))
        d.samples = Mock(return_value={"remote": {}})
        d.ledger = Mock()
        d.client = Mock()
        d.flow_step = Mock()
        a = dict(
            btih="b" * 40,
            metadata_file="x",
            machines=["remote"],
            download_mode=b2.MODE,
            plans={"remote": []},
            bt_first_ts=1,
            volunteers={},
            last_sample=0,
            empty_since=None,
        )
        with patch.object(daemon, "log"):
            d.step_active(a)
        d.flow_step.assert_called_once()
        d.transfer.assert_not_called()
        self.assertEqual(a["download_mode"], flow.MODE)

    def test_cache_only_never_contacts_dav(self):
        from tempfile import TemporaryDirectory
        from pathlib import Path
        import hashlib

        client = Mock(label="local")
        client.get_json.return_value = [0, 0, 0]
        client.peers.return_value = {"one": peer(uploaded=0)}
        digest = hashlib.sha1(b"test").hexdigest()
        order = dict(
            batch_id="1" * 32,
            limit=0,
            cache_only=True,
            leaders=[peer()["ip"]],
            jobs=[dict(piece=i, digest=digest, length=4) for i in range(3)],
        )

        def consume(cli, h, raw, jobs, *args, **kwargs):
            ids = [j["piece"] for j in jobs]
            return delivery.hot.FeedResult(ids, ids)

        with (
            TemporaryDirectory() as root,
            patch.object(delivery.ps, "PIKPAK_DIR", Path(root)),
            patch.object(delivery.ps, "download_dav") as dav,
            patch.object(delivery.hot, "feed", side_effect=consume),
        ):
            d = delivery.folder("a" * 40, "local", True)
            (d / ".verified-0").write_bytes(b"test")
            (d / ".verified-1").write_bytes(b"junk")
            result = delivery.deliver(
                client, "a" * 40, order, None, None, b"torrent", Mock()
            )
            self.assertEqual(result["served"], [0])
            self.assertEqual(result["network"]["read_bytes"], 0)
            dav.assert_not_called()

    def test_turnover_is_not_new_upload(self):
        rec = dict(
            eta=0,
            feedback_ts=10,
            last_cost=16 * MIB,
            debt=16 * MIB,
            raw_baseline={"one": (peer()["ip"], 8 * MIB)},
        )
        delivery.uptake(rec, {"one": peer(uploaded=12 * MIB)}, 15)
        self.assertEqual(rec["debt"], 12 * MIB)
        delivery.uptake(rec, {"two": peer(uploaded=30 * MIB)}, 20)
        delivery.uptake(rec, {"one": peer(uploaded=12 * MIB)}, 25)
        self.assertEqual(rec["debt"], 12 * MIB)
        delivery.uptake(rec, {"one": peer(uploaded=50 * MIB)}, 90)
        self.assertEqual(rec["eta"], 0.25)

    def test_supply_count_requires_unchoked_interest_and_protects_ceiling(self):
        t = dict(pieces_num=7956, pieces_have=88, state="downloading")
        self.assertEqual(
            flow.supply_count(
                t, peer(progress=0.975, flags="D H X", relevance=0.9749, up_speed=0)
            ),
            0,
        )
        self.assertEqual(
            flow.supply_count(t, peer(progress=0.975, flags="d u X", up_speed=0)), 0
        )
        self.assertEqual(
            flow.supply_count(t, peer(progress=0.975, flags="d U X", up_speed=0)), 1
        )
        # A 21.5% BT downloader must never hijack ceiling away from the 97.5% leader cluster.
        buyers = {
            "top": dict(progress=0.975, kind="slow", span=60, velocity=0.0, ext_velocity=0.0),
            "low": dict(progress=0.215, kind="active", span=60, velocity=0.002, ext_velocity=0.002),
        }
        self.assertEqual(flow.ceiling(buyers, buyers, 7956)[0], ["top"])

    def test_no_uptake_pauses_only_above_high_debt_floor(self):
        s = dict(eta=0.0, debt=flow.NO_UPTAKE_DEBT_FLOOR, last_injected=4 * MIB, feedback_ts=100)
        self.assertEqual(
            flow.decision(s, ["x"], None, 110, 4 * MIB), (0, "waiting peer uptake")
        )
        self.assertEqual(
            flow.decision(s, ["x"], None, 100 + flow.NO_UPTAKE_RETRY, 4 * MIB),
            (16, "supply"),
        )
        s["debt"] = flow.MAX_UNRETURNED
        self.assertEqual(
            flow.decision(s, ["x"], None, 100 + flow.NO_UPTAKE_RETRY, 4 * MIB),
            (0, "buffer full; waiting consumer upload"),
        )

    def test_dynamic_debt_window_and_fractional_room(self):
        # Fractional room < piece_size pauses cleanly instead of returning 1 piece ("supply").
        s = dict(eta=1.0, debt=int(508.5 * MIB), last_injected=4 * MIB, feedback_ts=10)
        self.assertEqual(
            flow.decision(s, ["x"], None, 60, 4 * MIB),
            (0, "buffer full; waiting consumer upload"),
        )
        # Before 60s warmup: stays at 512 MiB floor, expands immediately if fast.
        self.assertEqual(flow.debt_limit(dict(consume_bps=0, uptake_span=30)), 512 * MIB)
        self.assertEqual(flow.debt_limit(dict(absorb_bps=6 * MIB, uptake_span=30)), 1080 * MIB)
        # After 60s warmup: slow clamps to 256 MiB, fast expands up to 1.5 GiB.
        self.assertEqual(flow.debt_limit(dict(absorb_bps=100 * 1024, uptake_span=65)), 256 * MIB)
        self.assertEqual(flow.debt_limit(dict(absorb_bps=6 * MIB, uptake_span=65)), 1080 * MIB)
        self.assertEqual(flow.debt_limit(dict(absorb_bps=12 * MIB, uptake_span=65)), 1536 * MIB)
        # Dynamic boost scales batch size above 96 MiB on fast swarms.
        fast_state = dict(eta=1.0, debt=0, absorb_bps=6 * MIB, uptake_span=65)
        self.assertEqual(flow.decision(fast_state, ["x"], None, 100, 4 * MIB)[0], 45)

    def test_feedback_repays_debt_beyond_window(self):
        s = {}
        r = {"x": dict(uploaded=10 * MIB)}
        flow.report_delivery(s, 10, 16 * MIB, 16 * MIB, ["x"], r)
        r["x"]["uploaded"] = 14 * MIB
        flow.feedback(s, r, 30)
        self.assertEqual(s["debt"], 12 * MIB)
        self.assertAlmostEqual(s["eta"], 0.25)
        # Past 60s WINDOW: debt still drops, while wave eta stays frozen at 0.25.
        r["x"]["uploaded"] = 26 * MIB
        flow.feedback(s, r, 120)
        self.assertEqual(s["debt"], 0)
        self.assertAlmostEqual(s["eta"], 0.25)

    def test_near_finish_stall_grace(self):
        base = dict(started_ts=0, last_progress_ts=0, buyers={'a':dict(progress=0.97)})
        self.assertIsNone(flow.verdict(base, 14399))
        self.assertEqual(flow.verdict(base, 14400), '放弃·临门一脚4小时无进展')
        self.assertEqual(flow.verdict(dict(base,empty_since=0),600),'放弃·没人等')
        self.assertIsNone(flow.verdict(dict(base,hot_orders={'local':{}}),14400))

    def test_cheaters_and_completed_peers_never_extend_stall(self):
        a = dict(started_ts=0,last_progress_ts=0, volunteers={'x':dict(cheater='rewind')},
                 buyers={'x':dict(progress=0.999), 'seed':dict(progress=1), 'y':dict(progress=0.969)})
        self.assertEqual(flow.top_waiter_progress(a),0.969)
        self.assertEqual(flow.verdict(a,1800),'放弃·30分钟无进展')
