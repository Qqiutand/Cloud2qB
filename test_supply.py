from contextlib import ExitStack
import hashlib
import json
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import Mock, patch

import pikpak_auto_relay as daemon
import relay_baidu as bd
import relay_capture as capture
import relay_broker as broker
import relay_rolling as rolling
import relay_supply as supply
from test_book_source import response, LOCAL

H = "a" * 40
A = hashlib.md5(b"aaaa", usedforsecurity=False).hexdigest()
B = hashlib.md5(b"bbbb", usedforsecurity=False).hexdigest()
D = "/Baidu/books"
FILES = [dict(index=i, name="test/" + n, size=4) for i, n in enumerate([A, B])]


def job(length=2):
    parts = [dict(f, offset=0, length=length) for f in FILES]
    return dict(
        parts=parts,
        length=2 * length,
        piece=0,
        digest=hashlib.sha1(b"a" * length + b"b" * length).hexdigest(),
    )


def listing(cfg, base):
    if base != D:
        return []
    return [
        bd.ET.fromstring(
            f'<response xmlns="DAV:"><href>/dav{D}/{name}.pdf</href><propstat>'
            "<status>HTTP/1.1 200 OK</status><prop><getcontentlength>4</getcontentlength>"
            "</prop></propstat></response>"
        )
        for name in [A, B]
    ]


class Automation(unittest.TestCase):
    def setUp(self):
        contexts = ExitStack()
        self.addCleanup(contexts.close)
        self.enterContext = contexts.enter_context
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(bd, "CONFIG", self.root / "dav.json"))
        self.enterContext(patch.object(bd.ps, "PIKPAK_DIR", self.root / "runtime"))
        self.config()

    def config(self, **overrides):
        cfg = dict(
            enabled=True,
            username="test",
            password="test",
            auto_sync=True,
            root=bd.ROOT,
            allowed_hashes=[H],
            source_dirs=[D + "/", D],
        )
        cfg.update(overrides)
        bd.CONFIG.write_text(json.dumps(cfg))
        bd.CONFIG.chmod(0o600)

    def daemon(self):
        for name in (
            "connect_local",
            "try_connect_remote",
        ):
            self.enterContext(patch.object(daemon, name, create=True, return_value=None))
        for name in ("RELAY_STATE_PATH", "COOLDOWN_PATH"):
            self.enterContext(patch.object(daemon, name, self.root / name))
        self.enterContext(
            patch.object(daemon.QuantifiedRelayDaemon, "ledger_rows", return_value=[])
        )
        self.enterContext(
            patch.object(
                daemon.QuantifiedRelayDaemon,
                "bonus_pending",
                create=True,
                return_value={},
            )
        )
        self.enterContext(patch.object(rolling, "Dispatcher"))
        self.enterContext(patch.object(daemon, "log"))
        d = daemon.QuantifiedRelayDaemon()
        self.addCleanup(d.pool.shutdown)
        d.capacity = Mock(return_value=(0, 0))
        return d

    def test_first_probe_and_migration(self):
        d = self.daemon()
        d.step_probes()
        self.assertGreater(d.discover_after, time.time())
        d.step_probes()
        d.capacity.assert_called_once()
        d.prepare = Mock(side_effect=StopIteration)
        d.migrate = Mock()
        a = dict(btih=H, preparing=True)
        with self.assertRaises(StopIteration):
            d.step_active(a)
        a.update(plans={}, books={A: 4}, bd_remote_dir=bd.ROOT + H)
        for _ in range(2):
            with self.assertRaises(StopIteration):
                d.step_active(a)
        d.migrate.assert_called_once()

    def test_atomic_concurrent_claims_restart_and_stale_order(self):
        path = self.root / "new" / "claims.json"
        store = broker.ClaimStore(path)
        with ThreadPoolExecutor(max_workers=32) as pool:
            self.assertEqual(
                sum(
                    pool.map(
                        lambda i: store.claim(H, 2, "pikpak", owner_key=str(i)),
                        range(100),
                    )
                ),
                1,
            )
            self.assertEqual(
                sum(pool.map(lambda i: store.claim_books(H, [A, B], str(i)), range(100))),
                1,
            )
            list(pool.map(lambda i: store.claim(H, i + 100, bd.SOURCE), range(32)))
            list(pool.map(lambda i: store.release(H, i + 100), range(32)))
        store.release(H, 2, owner_key="wrong")
        store.release_books(H, [A, B], "wrong")
        loaded = broker.ClaimStore(path)
        self.assertEqual(loaded.claims, store.claims)
        self.assertEqual(len(loaded.claims), 1)
        self.assertEqual(len(loaded.books), 2)
        self.assertFalse(store.claim_books(H, [A, "c" * 32], "other"))
        self.assertEqual(len(store.books), 2)

    def test_cross_file_density_budget_and_cache(self):
        books = {A: 4, B: 4}
        split = broker.split_dual_cloud
        self.assertTrue(split([job(1)], books, bd_quota=8)[0])
        self.assertFalse(split([job(1)], books, bd_quota=8, utility_threshold=0.251)[0])
        self.assertFalse(split([job()], books, bd_quota=7)[0])
        self.assertEqual(split([job()], books, bd_quota=8)[0][0]["book_limit"], 8)
        self.assertEqual(
            split([job()], books, bd_quota=4, cached_bytes={A: 4})[0][0]["book_limit"],
            4,
        )
        self.assertFalse(split([job()], books, bd_quota=4, cached_bytes={A: 3})[0])
        for dirs in [{A: D}, {A: D, B: bd.ROOT + H}]:
            self.assertFalse(split([job()], books, bd_quota=8, task=dict(book_dirs=dirs))[0])
        self.assertFalse(split([job()], books, bd_quota=8, states=[2])[0])

    def test_scoped_orders_actual_meter_cache_and_lease_cleanup(self):
        task = dict(book_dirs={A: D, B: D}, book_files={A: A + ".pdf", B: B, "c" * 32: "unused"})
        jobs, _ = broker.split_dual_cloud(
            [job(), dict(job(), piece=1)], {A: 4, B: 4}, task=task, bd_quota=8
        )
        bank = {}
        orders = rolling.enqueue(bank, jobs, [], False)
        self.assertEqual([o["limit"] for o in orders], [8, 0])
        d = rolling.Dispatcher(Mock())
        for pool in [d.books, d.dav, d.feeders, d.cache_pool]:
            self.addCleanup(pool.shutdown)
        cli = Mock(label=LOCAL)
        cli.get_json.return_value = [0, 0]
        d.authorize((H, LOCAL), [0, 1], time.time())
        with patch.object(bd, "direct") as direct, patch.object(bd.time, "sleep"):
            direct.return_value.open.side_effect = [
                response(b"aaaa"),
                response(b"bbbb"),
            ]
            for o in orders:
                o.update(cloud_source=bd.SOURCE)
                self.assertEqual(set(o["book_files"]), {A, B})
                r = d._fetch(cli, H, o, None, D)
                self.assertEqual(r["status"], "verified")
                self.assertEqual(r["network"]["read_bytes"], o["limit"])
                self.assertEqual(d.broker.books, {})
            self.assertEqual(direct.return_value.open.call_count, 2)
            with patch.object(d.reader, "fetch", side_effect=ValueError):
                self.assertEqual(d._fetch(cli, H, orders[1], None, D)["status"], "failed")
                self.assertFalse(d.broker.books)

    def test_refresh_deletion_and_revocation(self):
        m = supply.SupplyManager()
        task = {"btih": H}
        with (
            patch.object(bd, "listing", side_effect=listing) as ls,
            patch.object(m, "save", wraps=m.save) as save,
        ):
            self.assertEqual(m.sync({H: FILES}), (0, 2))
            save.assert_called_once()
            self.assertEqual(ls.call_count, 2)
        self.assertTrue(supply.SupplyManager().apply(task, FILES))
        self.assertEqual(task["book_dirs"], {A: D, B: D})
        self.config(source_dirs=[])
        self.assertFalse(m.apply(task, FILES))
        self.assertNotIn("books", task)
        self.config()
        self.assertTrue(m.apply(task, FILES))
        with patch.object(bd, "listing", return_value=[]):
            m.sync({H: FILES})
        self.assertFalse(m.apply(task, FILES))
        self.assertEqual(supply.SupplyManager().index["books"], {})
        self.config(allowed_hashes=[])
        with patch.object(bd, "listing") as ls:
            m.sync({H: FILES})
            ls.assert_not_called()

    def test_daemon_applies_worker_results(self):
        d = self.daemon()
        a = d.active[H] = dict(btih=H, machines=[LOCAL])
        d.client = Mock()
        d.client.return_value.files.return_value = FILES
        with patch.object(bd, "listing", side_effect=listing):
            d.supply_step(1000)
            d.supply_future.result(timeout=3)
            d.supply_step(1001)
        self.assertTrue(bd.has_baidu(a))
        self.assertEqual(a["book_indexes"], [0, 1])

    def test_mkdir_without_sync_and_scope(self):
        self.config(auto_sync=False, auto_mkdir=True)
        d = self.daemon()
        with (
            patch.object(bd, "listing", return_value=[]),
            patch.object(bd, "direct_method") as req,
        ):
            req.return_value.status = 201
            d.supply_step(2000)
            self.assertEqual(d.supply_future.result(timeout=3), (1, 0))
            self.assertEqual(req.call_args.args[:2], ("MKCOL", bd.DAV + bd.ROOT + H))
            for path in (bd.ROOT + "b" * 40, D + "/" + H, bd.ROOT + H + "/file"):
                with self.assertRaises(ValueError):
                    bd.mkdir(path, bd.settings())
            req.assert_called_once()

    def test_config_flags_and_capture_denials(self):
        for extra in [
            dict(auto_mkdir="true"),
            dict(auto_move=True),
            dict(auto_sync=1),
            dict(auto_capture="yes"),
            dict(source_dirs=["/Baidu/%2e%2e/data"]),
        ]:
            self.config(**extra)
            with self.assertRaises(ValueError):
                bd.settings()
        self.config(auto_capture=True, torrent_files={H: "/tmp/example.torrent"})
        with (
            patch.object(supply, "metadata", return_value=(None, FILES)),
            patch.object(bd, "listing", side_effect=listing),
            patch.object(bd, "direct") as op,
        ):
            for h, n, data in [(H, A, b"wrong"), ("b" * 40, A, b"aaaa")]:
                with self.assertRaises(PermissionError):
                    capture.publish(h, n, data, bd.settings())
            with patch.object(bd, "listing", return_value=listing(None, D)):
                with self.assertRaises(FileExistsError):
                    capture.publish(H, A, b"aaaa", bd.settings())
            op.assert_not_called()

    def test_provider_notification_does_not_grant_access(self):
        manager = supply.SupplyManager()
        with self.assertRaises(PermissionError):
            supply.request_refresh("b" * 40)
        self.assertFalse(manager.consume_refresh())
        supply.request_refresh(H)
        supply.request_refresh(H)
        self.assertTrue(manager.consume_refresh())
        self.assertFalse(manager.consume_refresh())
        self.assertFalse(manager.apply({"btih": H}, FILES))

    def test_shared_cap_prevents_cross_cloud_overspend(self):
        pp = dict(job(), piece=1, parts=[dict(FILES[0], name="other", length=4, offset=0)])
        selected, fallback = broker.split_dual_cloud(
            [job(), pp], {A: 4, B: 4}, bd_quota=8, pp_quota=8, shared_quota=10
        )
        self.assertEqual(len(selected), 1)
        self.assertFalse(fallback)

    def test_expired_grant_keeps_verified_book_in_lru_cache(self):
        reader = bd.Reader()
        meter = bd.ps.BatchMeter(None, 4)
        grant = Mock(side_effect=[True, True, False])
        with patch.object(bd, "direct") as op:
            op.return_value.open.return_value = response(b"aaaa")
            with self.assertRaisesRegex(PermissionError, "expired book grant"):
                reader.read(H, FILES[0], meter, grant)
            self.assertEqual(reader.read(H, FILES[0], meter, lambda: True), b"aaaa")
            op.return_value.open.assert_called_once()
            self.assertEqual(meter.pulled, 4)

    def test_mid_read_revocation_never_caches(self):
        reader = bd.Reader()
        cfg = bd.settings()
        with (
            patch.object(bd, "settings", side_effect=[cfg, cfg, {}]),
            patch.object(bd, "direct") as op,
        ):
            op.return_value.open.return_value = response(b"aaaa")
            with self.assertRaisesRegex(PermissionError, "revoked book grant"):
                reader.read(H, FILES[0], bd.ps.BatchMeter(None, 4), lambda: True)
        self.assertFalse(reader.cache)

    def test_refresh_local_scoped_and_authenticated(self):
        with patch.object(bd, "direct") as op:
            request = op.return_value.open
            with self.assertRaises(PermissionError):
                bd.refresh_openlist_dir("/Baidu/other", bd.settings())
            request.assert_not_called()
            request.side_effect = [
                response(b'{"code":200,"data":{"token":"test"}}'),
                response(b'{"code":200}'),
            ]
            self.assertTrue(bd.refresh_openlist_dir(bd.ROOT + H, bd.settings()))
            login, listing = [c.args[0] for c in request.call_args_list]
            self.assertTrue(login.full_url.endswith("/api/auth/login"))
            self.assertEqual(listing.full_url, bd.DAV.removesuffix("/dav") + "/api/fs/list")
            self.assertEqual(listing.get_header("Authorization"), "test")
            self.assertEqual(
                json.loads(listing.data), dict(path=bd.ROOT + H, refresh=True, page=1, per_page=1)
            )

    def test_bad_login_does_not_list(self):
        with patch.object(bd, "direct") as op:
            op.return_value.open.return_value = response(b'{"code":403}')
            self.assertFalse(bd.refresh_openlist_dir(bd.ROOT, bd.settings()))
            op.return_value.open.assert_called_once()

    def test_reserved_flags_cannot_expand_scope(self):
        self.config(auto_rapid_active=False)
        self.assertFalse(bd.permitted("b" * 40, {}, bd.settings()))
        for invalid in ["yes", True, 1, None]:
            self.config(auto_rapid_active=invalid)
            with self.assertRaises(ValueError):
                bd.settings()
