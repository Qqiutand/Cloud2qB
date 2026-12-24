"""Offline regression tests shared by the generic and the legacy two-node scheduler."""

import hashlib
import io
import json
import os
from pathlib import Path
import secrets
import tempfile
import time
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

import pikpak_auto_relay as relay
import relay_baidu as bd
import relay_b2 as b2
import relay_rolling as rolling

H = "a" * 40
LOCAL = "local"
REMOTE = "remote"


def part(data, start=0, end=None, index=0):
    name = hashlib.md5(data, usedforsecurity=False).hexdigest()
    return dict(
        index=index,
        name="pack/" + name + ".pdf",
        size=len(data),
        offset=start,
        length=(len(data) if end is None else end) - start,
    )


def piece(payload, *parts):
    return dict(
        piece=0,
        parts=parts,
        length=len(payload),
        digest=hashlib.sha1(payload).hexdigest(),
    )


def response(payload, status=200):
    resp = io.BytesIO(payload)
    resp.status = status
    resp.headers = {"Content-Length": str(len(payload))}
    return resp


class BookSource(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.config = self.root / "reader.json"
        self.cfg = dict(
            enabled=True,
            username="test",
            password=secrets.token_hex(),
            allowed_hashes=[H],
        )
        self.config.write_text(json.dumps(self.cfg))
        self.config.chmod(0o600)
        self.task = dict(
            btih=H, name="r_123", remote_dir=bd.ROOT + H, cloud_source=bd.SOURCE
        )
        for obj, key, value in [
            (bd, "CONFIG", self.config),
            (bd.ps, "PIKPAK_DIR", self.root),
        ]:
            context = patch.object(obj, key, value)
            context.start()
            self.addCleanup(context.stop)
        self.reader = bd.Reader()
        self.meter = bd.ps.BatchMeter(None, 1024)
        self.daemon = relay.QuantifiedRelayDaemon.__new__(relay.QuantifiedRelayDaemon)
        self.daemon.state = {}
        self.daemon.daily = {}
        self.daemon.save = Mock()
        self.daemon.jobs = {}
        self.daemon.protected = set()

    def test_config_mode_symlink_and_missing(self):
        self.assertEqual(bd.settings(), self.cfg)
        self.config.chmod(0o640)
        with self.assertRaises(PermissionError):
            bd.settings()
        real = self.config.rename(self.root / "real")
        self.assertFalse(bd.settings())
        self.config.symlink_to(real)
        with self.assertRaises(OSError):
            bd.settings()

    def test_scope_and_pinned(self):
        for change in [
            dict(btih="a" * 39),
            dict(btih="b" * 40),
            dict(category="meta_index"),
            dict(name="protected.torrent", pinned=True),
            dict(tags="pinned"),
            dict(is_metadata=True),
            dict(remote_dir=bd.ROOT + H + "/.."),
            dict(webseed_registered=True),
        ]:
            with self.subTest(change=change), self.assertRaises(PermissionError):
                relay.check_folder(dict(self.task, **change))
        with patch.object(bd.config, "PROTECTED_HASHES", {H}):
            self.assertFalse(bd.permitted(H, self.task, self.cfg))

    def test_direct_opener_never_uses_system_proxy_or_redirects(self):
        with patch.dict(os.environ, {"http_proxy": "http://invalid.invalid:88"}):
            opener = bd.direct()
        self.assertFalse(
            any(
                isinstance(x, bd.urllib.request.ProxyHandler) and x.proxies
                for x in opener.handlers
            )
        )
        guard = next(x for x in opener.handlers if isinstance(x, bd.NoRedirect))
        self.assertIsNone(
            guard.redirect_request(None, None, 302, "", {}, "https://example.com/")
        )

    def test_only_listed_authorized_directories_are_available(self):
        def folder(name):
            return (
                "<response><href>/dav" + bd.ROOT + name + "/</href><propstat><prop>"
                "<resourcetype><collection/></resourcetype></prop></propstat></response>"
            )

        xml = (
            '<multistatus xmlns="DAV:">'
            + folder(H)
            + folder("b" * 40)
            + "</multistatus>"
        )
        with patch.object(bd, "direct") as direct:
            self.assertFalse(bd.available({}))
            direct.assert_not_called()
            direct.return_value.open.return_value = response(xml.encode(), 207)
            self.assertEqual(bd.available(self.cfg), {H})

    def test_ambiguous_pikpak_alias_never_falls_through(self):
        row = dict(
            btih=H, name="f_123.torrent", live_seeders=0, live_leechers=3, size_gb=4
        )
        with (
            patch.object(relay, "refresh_triage_cache", create=True),
            patch.object(relay, "catalog_for_discovery", return_value={H: row}),
            patch.object(relay, "load_retired_hashes", return_value=set()),
            patch.object(relay, "dav_auth"),
            patch.object(
                bd.ps, "webdav_propfind_children", return_value=["/My Pack/123"]
            ),
            patch.object(bd, "available", return_value=set()) as ready,
        ):
            self.assertEqual(relay.discover_mypack_candidates(set(), {}), [])
            ready.return_value = {H}
            self.assertEqual(relay.discover_mypack_candidates({H}, {}), [])
            result = relay.discover_mypack_candidates(set(), {})
            self.assertEqual(len(result), 1)
            self.assertTrue(bd.enabled(result[0]))
            self.assertEqual(result[0]["remote_dir"], bd.ROOT + H)

    def test_inventory_exact_folder_and_size_only(self):
        good, wrong, short = (
            part(b"good"),
            part(b"else", index=1),
            part(b"tiny", index=2),
        )

        def row(digest, prefix, size):
            return (
                f"<response><href>{prefix}/{digest}</href><propstat><prop><getcontentlength>{size}</getcontentlength>"
                "</prop><status>HTTP/1.1 200 OK</status></propstat></response>"
            )

        prefix = "/dav" + bd.ROOT + H
        xml = (
            '<multistatus xmlns="DAV:">'
            + row(bd.book(good), prefix, 4)
            + row(bd.book(wrong), "/dav/other", 4)
            + row(bd.book(short), prefix, 3)
            + "</multistatus>"
        )
        with (
            patch.object(bd, "direct") as direct,
            patch.object(relay, "webseed_admin_post") as admin,
        ):
            direct.return_value.open.return_value = response(xml.encode(), 207)
            self.assertTrue(relay.register(self.task, [good, wrong, short]))
            req = direct.return_value.open.call_args.args[0]
            self.assertEqual(
                (req.get_method(), req.get_header("Depth")), ("PROPFIND", "1")
            )
            self.assertEqual(self.task["book_indexes"], [0])
            admin.assert_not_called()

    def test_cross_file_and_tail_cached(self):
        left, right = b"abcdef", b"ghijk"
        first = piece(b"efgh", part(left, 4), part(right, 0, 2, 1))
        last = dict(piece(b"ijk", part(right, 2)), piece=1)
        with (
            patch.object(bd, "direct") as direct,
            patch.object(bd.time, "sleep") as sleep,
        ):
            op = direct.return_value.open
            op.side_effect = [response(left), response(right)]
            for job in (first, last):
                self.reader.fetch(H, job, self.root, self.meter, lambda: True)
            self.assertEqual(op.call_count, 2)
            for call in op.call_args_list:
                req = call.args[0]
                self.assertEqual(req.get_method(), "GET")
                self.assertNotIn("Range", req.headers)
                self.assertTrue(req.full_url.startswith(bd.DAV + bd.ROOT + H + "/"))
            self.assertEqual(sleep.call_count, 1)
            self.assertTrue(0.65 < sleep.call_args.args[0] <= 2.1)
            self.assertEqual(self.meter.pulled, 11)
            self.assertEqual((self.root / ".verified-0").read_bytes(), b"efgh")
            self.assertEqual((self.root / ".verified-1").read_bytes(), b"ijk")

    def test_bad_http_and_digest_never_publish(self):
        good = b"good"
        short = response(b"go")
        short.headers["Content-Length"] = "4"
        for resp, payload, expected in [
            (response(good, 206), good, 0),
            (response(good + b"x"), good, 0),
            (short, good, 2),
            (response(b"evil"), good, 4),
            (response(good), b"evil", 4),
        ]:
            with self.subTest(payload=payload), patch.object(bd, "direct") as direct:
                direct.return_value.open.return_value = resp
                m = bd.ps.BatchMeter(None, 4)
                with self.assertRaises((ValueError, OSError)):
                    bd.Reader().fetch(
                        H, piece(payload, part(good)), self.root, m, lambda: True
                    )
                self.assertEqual(m.pulled, expected)
                self.assertFalse((self.root / ".verified-0").exists())

    def test_throttle_and_revocation(self):
        with patch.object(bd, "direct") as direct:
            op = direct.return_value.open
            op.side_effect = HTTPError(bd.DAV, 429, "slow", {}, None)
            with self.assertRaises(PermissionError):
                self.reader.read(H, part(b"x"), self.meter, lambda: False)
            op.assert_not_called()
            with self.assertRaises(HTTPError):
                self.reader.read(H, part(b"x"), self.meter, lambda: True)
            with self.assertRaises(RuntimeError):
                self.reader.read(H, part(b"y"), self.meter, lambda: True)
            op.assert_called_once()

    def test_quota_covers_entire_book_not_piece(self):
        p = part(b"12345", 1, 2)
        job = piece(b"2", p)
        books = {bd.book(p): 5}
        self.assertEqual(bd.plan([job], books, 4), [])
        self.assertEqual(bd.plan([job], {}, 10), [])
        self.assertEqual(bd.plan([piece(b"2", dict(p, offset=5))], books, 10), [])
        bank = {}
        orders = rolling.enqueue(bank, bd.plan([job], books, 5), [], False)
        self.assertEqual(orders[0]["meter_limit"], 5)
        self.assertEqual(bank["limit"], 5)
        self.task["hot_orders"] = {REMOTE: bank}
        self.assertEqual(b2.shared_remaining({}, {H: self.task}), b2.ACCOUNT_CAP)
        self.assertEqual(
            bd.policy.local_charge({}, {H: dict(self.task, machines=[REMOTE])}),
            bank["reserve"],
        )

    def test_crash_recovery_daily_and_uncertain_split(self):
        bank = {}
        order = rolling.enqueue(
            bank, [dict(piece=1, length=2, book_limit=8)], [], False
        )[0]
        order["cloud_source"] = bd.SOURCE
        meter = rolling.delivery.meter_for(H, REMOTE, order)
        meter.pulled, meter.pending = 5, 3
        meter.save()
        self.task.update(
            hot_orders={REMOTE: bank},
            flows={REMOTE: {}},
            machines=[REMOTE],
            started_ts=1,
        )
        d = self.daemon
        with (
            patch.object(relay, "log"),
            patch.multiple(
                relay,
                LEDGER_JSONL=self.root / "ledger.jsonl",
                LEDGER_MD=self.root / "ledger.md",
                HISTORY_MD=self.root / "history.md",
            ),
        ):
            d.collect_hot(self.task, REMOTE)
            d.collect_hot(self.task, REMOTE)
            entry = json.loads(relay.LEDGER_JSONL.read_text())
            self.assertIn("[BD]", relay.HISTORY_MD.read_text())
        self.assertFalse(d.daily)
        self.assertEqual(d.state["uncertain_baidu_bytes"], 3)
        self.assertNotIn("uncertain_downlink_bytes", d.state)
        self.assertEqual(entry["baidu_pulled_bytes"], 5)
        self.assertEqual(entry["daily_baidu_pulled_bytes"], 5)
        self.assertEqual(entry["pikpak_pulled_bytes"], 0)
        self.assertEqual(self.task["flows"][REMOTE]["debt"], 8)

    def test_no_cloud_delete_or_inferred_graduation(self):
        a = self.task
        a.update(
            ending="毕业",
            stable=1,
            graduated_ready=2,
            verified_folder=a["remote_dir"],
            machines=[LOCAL],
            end_snapshot="saved",
            plans={LOCAL: []},
            volunteers={},
        )
        d = self.daemon
        d.active = {H: a}
        d.ledger = d.record_archive = Mock()
        d.client = Mock()
        d.client.return_value.torrents.return_value = {}
        with (
            patch.object(relay, "webseed_admin_post") as admin,
            patch.object(relay, "record_high_peers"),
            patch.object(relay, "log"),
            patch.object(relay.batch, "run"),
            patch.object(relay, "append_retired_hash"),
        ):
            with self.assertRaises(RuntimeError):
                d.finish(a)
            d.client.assert_not_called()
            a["stable"] = 2
            d.finish(a)
            admin.assert_not_called()
            self.assertFalse(d.active)

    def test_controller_grants_only_fully_covered_jobs(self):
        d = self.daemon
        d.dispatcher = Mock()
        d.capacity = Mock(return_value=(0, 10**9))
        d.downlink_room = Mock(return_value=0)
        cli = Mock(label=LOCAL)
        d.client = Mock(return_value=cli)
        cli.piece_size.return_value = 4096
        cli.piece_availability.return_value = [3] * 12 + [4] * 88
        cli.get_json.side_effect = lambda path: (
            {"listen_port": 1234} if "preferences" in path else [0] * 100
        )
        ip = "192.0.2.1"
        peers = {"p": dict(ip=ip, uploaded=0, progress=0.88, client="qBittorrent")}
        p = part(b"book", 0, 2)
        self.task.update(
            machines=[LOCAL],
            plans={LOCAL: [dict(index=0)]},
            books={bd.book(p): 4},
            book_dirs={bd.book(p): bd.ROOT + H},
            buyers={
                ip: dict(
                    kind="active", span=40, progress=0.7, velocity=0, ext_velocity=0
                )
            },
            hot_orders={},
            flows={LOCAL: {}},
            online=0,
            verified_folder=self.task["remote_dir"],
        )
        with (
            patch.object(relay, "log"),
            patch.object(relay, "dav_auth") as pikpak,
            patch.object(
                rolling.delivery,
                "plan",
                return_value=[piece(b"bo", p), piece(b"xx", part(b"xx"))],
            ),
        ):
            d.flow_step(
                self.task,
                LOCAL,
                peers,
                dict(state="downloading", pieces_num=100, num_seeds=3),
                time.time(),
            )
            pikpak.assert_not_called()
            d.downlink_room.assert_not_called()
            d.dispatcher.submit.assert_called_once()
            order = d.dispatcher.submit.call_args.args[2]
            self.assertTrue(bd.enabled(order))
            self.assertEqual(order["limit"], 4)
            self.assertNotIn(self.cfg["password"], json.dumps(self.task))
