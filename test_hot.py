"""Offline tests: python3 -B test_hot.py"""

import hashlib
import tempfile
import threading
import time
import unittest
import warnings
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import libtorrent as lt

if __package__:
    from . import relay_hot as hot
else:
    import relay_hot as hot


SIZE = 64 * 1024
PIECES = [bytes(range(256)) * 256, b"b" * SIZE, b"c" * SIZE, b"short tail\x00" * 1919]
JOBS = [{"piece": i, "length": len(p), "digest": hashlib.sha1(p).hexdigest()} for i, p in enumerate(PIECES)]
INFO = {
    b"name": b"synthetic",
    b"piece length": SIZE,
    b"pieces": b"".join(hashlib.sha1(p).digest() for p in PIECES),
    b"files": [
        {b"path": [b"left"], b"length": 14321},
        {b"path": [b"right"], b"length": sum(map(len, PIECES)) - 14321},
    ],
}
HASH = hashlib.sha1(lt.bencode(INFO)).hexdigest()
RAW = lt.bencode({b"info": INFO})


class Client:
    label = "local"

    def __init__(self, states):
        self.states = states
        self.endpoints = []

    def post_form(self, path, params):
        assert path == "/api/v2/torrents/addPeers"
        assert set(params) == {"hashes", "peers"} and params["hashes"] == HASH
        host, port = params["peers"].split(":")
        assert host == "127.0.0.1" and 0 < int(port) < 65536
        self.endpoints.append((host, int(port)))

    def get_json(self, path):
        assert path == "/api/v2/torrents/pieceStates?hash=" + HASH
        return self.states()


class Receiver(Client):
    """Only substitute the qB HTTP adapter; do a real BT handshake and transfer."""

    def __init__(self, root):
        super().__init__(lambda: [2 if self.handle.have_piece(i) else 0 for i in range(len(PIECES))])
        params = lt.session_params()
        params.settings = {
            "listen_interfaces": "127.0.0.1:0",
            "outgoing_interfaces": "127.0.0.1",
            "enable_dht": False,
            "dht_bootstrap_nodes": "",
            "webtorrent_stun_server": "",
            "enable_lsd": False,
            "enable_upnp": False,
            "enable_natpmp": False,
            "enable_ip_notifier": False,
            "enable_outgoing_utp": False,
            "enable_incoming_utp": False,
            "allow_multiple_connections_per_ip": True,
        }
        allowed = lt.ip_filter()
        allowed.add_rule("0.0.0.0", "255.255.255.255", 1)
        allowed.add_rule("::", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", 1)
        allowed.add_rule("127.0.0.1", "127.0.0.1", 0)
        params.ip_filter = allowed
        self.session = lt.session(params)
        torrent = lt.add_torrent_params()
        torrent.ti = lt.torrent_info(RAW)
        torrent.save_path = str(root)
        f = lt.torrent_flags
        torrent.flags = f.apply_ip_filter | f.disable_pex | f.disable_dht | f.disable_lsd
        self.handle = self.session.add_torrent(torrent)
        deadline = time.monotonic() + 3
        while self.handle.status(0).state != lt.torrent_status.downloading:
            if time.monotonic() > deadline:
                raise TimeoutError("synthetic receiver not ready")
            time.sleep(0.02)

    def post_form(self, path, params):
        super().post_form(path, params)
        host, port = params["peers"].split(":")
        self.handle.connect_peer((host, int(port)))

    def close(self):
        del self.session


class HotTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.stage = self.root / "stage"
        self.stage.mkdir()
        self.work = self.root / "scratch"
        self.work.mkdir()

    def stage_piece(self, i):
        (self.stage / f".verified-{i}").write_bytes(PIECES[i])

    def feed(self, client, jobs, timeout=8):
        return hot.feed(client, HASH, RAW, jobs, self.stage, self.work, timeout)

    def test_stream_to_pinned_receiver(self):
        receiver = Receiver(self.root / "rx")
        self.addCleanup(receiver.close)

        def jobs():
            for i in (0, 2, 3):
                self.stage_piece(i)
                yield JOBS[i]
                if i == 0:
                    deadline = time.monotonic() + 4
                    while not receiver.handle.have_piece(i) and time.monotonic() < deadline:
                        time.sleep(0.02)
                    self.assertTrue(receiver.handle.have_piece(i))

        result = hot.feed(
            receiver,
            HASH,
            RAW,
            jobs(),
            self.stage,
            self.work,
            timeout=8,
            receiver_port=receiver.session.listen_port(),
        )
        self.assertEqual(result.served_ids, [0, 2, 3])
        self.assertFalse(receiver.endpoints)

    def test_real_upload(self):
        self.stage_piece(0)  # crosses files
        self.stage_piece(3)  # short final piece
        receiver = Receiver(self.root / "rx")
        try:
            result = self.feed(receiver, JOBS)
            self.assertEqual(result, [0, 3])
            self.assertEqual(result.served_ids, [0, 3])
            self.assertEqual(receiver.states(), [2, 0, 0, 2])
            self.assertEqual(len(receiver.endpoints), 1)
        finally:
            receiver.close()
        files = self.root / "rx" / "synthetic"
        content = (files / "left").read_bytes() + (files / "right").read_bytes()
        self.assertEqual(content[:SIZE], PIECES[0])
        self.assertEqual(content[3 * SIZE :], PIECES[3])
        self.assertEqual((self.stage / ".verified-0").read_bytes(), PIECES[0])
        self.assertEqual(list(self.work.iterdir()), [])

    def test_simultaneous_same_hash(self):
        self.stage_piece(1)
        self.stage_piece(2)
        receiver = Receiver(self.root / "rx")
        barrier = threading.Barrier(2, timeout=4)
        original = receiver.post_form

        def post(path, params):
            barrier.wait()
            self.assertEqual(len(list(self.work.iterdir())), 2)
            original(path, params)

        receiver.post_form = post
        try:
            with ThreadPoolExecutor(2) as pool:
                first, second = [pool.submit(self.feed, receiver, [JOBS[i]]) for i in (1, 2)]
                self.assertEqual(first.result().served_ids, [1])
                self.assertEqual(second.result().served_ids, [2])
            self.assertEqual(len(set(receiver.endpoints)), 2)
            self.assertEqual(receiver.states(), [0, 2, 2, 0])
        finally:
            receiver.close()
        self.assertEqual(list(self.work.iterdir()), [])

    def test_validation(self):
        self.stage_piece(0)
        (self.stage / ".verified-2").write_bytes(b"wrong length")
        (self.stage / ".verified-3").write_bytes(bytes(len(PIECES[3])))
        (self.stage / "other").write_bytes(PIECES[1])
        (self.stage / ".verified-1").symlink_to("other")
        client = Client(lambda: [2] * 4)
        jobs = [
            JOBS[0] | {"piece": -1},
            JOBS[0] | {"piece": False},
            JOBS[0] | {"piece": 4},
            JOBS[0] | {"length": SIZE - 1},
            JOBS[0] | {"digest": "0" * 40},
        ]
        self.assertEqual(self.feed(client, jobs + JOBS[1:]), [])
        self.assertEqual(hot.feed(client, "0" * 40, RAW, JOBS, self.stage, self.work), [])
        self.assertEqual(hot.feed(client, HASH, b"invalid", JOBS, self.stage, self.work), [])
        client.label = "unknown"
        self.assertEqual(self.feed(client, JOBS), [])
        self.assertEqual(client.endpoints, [])

    def test_completion_from_elsewhere_and_timeout(self):
        self.stage_piece(1)
        client = Client(lambda: [0, 2, 2, 0])
        result = self.feed(client, [*JOBS, JOBS[1]])
        self.assertIsInstance(result, list)
        self.assertEqual(result, [1])
        self.assertEqual(result.served_ids, [])
        client.states = lambda: [2, 1]
        self.assertEqual(self.feed(client, JOBS, timeout=0.4), [])
        self.assertEqual(len(client.endpoints), 2)
        self.assertEqual(list(self.work.iterdir()), [])

    def test_no_discovery_or_downloads(self):
        url = b"http://127.0.0.1:1/"
        raw = lt.bencode(
            {
                b"info": INFO,
                b"announce": url,
                b"announce-list": [[url]],
                b"url-list": [url],
                b"httpseeds": [url],
                b"nodes": [[b"127.0.0.1", 1]],
            }
        )
        ti = hot._metadata(HASH, raw)
        with warnings.catch_warnings():
            # libtorrent 2.1 deprecates these torrent_info inspection APIs.
            warnings.simplefilter("ignore", DeprecationWarning)
            self.assertFalse(list(ti.trackers()))
            self.assertFalse(list(ti.web_seeds()))
            self.assertFalse(list(ti.nodes()))
        flags = hot._torrent_params(ti, str(self.work)).flags
        f = lt.torrent_flags
        for flag in (f.apply_ip_filter, f.upload_mode, f.default_dont_download, f.disable_pex):
            self.assertTrue(flags & flag)
        self.assertFalse(flags & (f.auto_managed | f.seed_mode))

    def test_cleanup_after_client_exception(self):
        self.stage_piece(2)

        def fail():
            raise TimeoutError("synthetic qB timeout")

        with self.assertRaises(TimeoutError):
            self.feed(Client(fail), JOBS)
        self.assertEqual(list(self.work.iterdir()), [])

    def test_exact_peer_filters_without_opening_remote_listener(self):
        self.assertEqual(hot.config.routes({}), {"local": ("127.0.0.1", "127.0.0.1")})
        routes = hot.config.routes(dict(enabled=True, bind_ip="198.51.100.1", peer_ip="198.51.100.2"))
        for name, bind, peer in [
            ("remote", "198.51.100.1", "198.51.100.2"),
            ("local", "127.0.0.1", "127.0.0.1"),
        ]:
            params = hot._session_params(*routes[name])
            self.assertEqual(params.settings["listen_interfaces"], bind + ":0")
            self.assertEqual(params.ip_filter.access(peer), 0)
            addresses = {"198.51.100.3", "198.51.100.1", "127.0.0.1", "127.0.0.2", "::1", "192.0.2.1"}
            for addr in addresses - {peer}:
                self.assertEqual(params.ip_filter.access(addr), 1)
            for feature in ("dht", "upnp", "natpmp", "lsd", "outgoing_tcp", "outgoing_utp", "incoming_utp"):
                self.assertFalse(params.settings["enable_" + feature])

    def test_partial_ids_requires_actual_uploaded_block(self):
        self.stage_piece(1)
        # External completion with zero bytes uploaded by our sidecar must NEVER count as served even with partial_ids.
        client = Client(lambda: [0, 2, 0, 0])
        res = hot.feed(client, HASH, RAW, [JOBS[1]], self.stage, self.work, timeout=4, partial_ids={1})
        self.assertEqual(res, [1])
        self.assertEqual(res.served_ids, [])

    def test_partial_piece_rescue_completes_real_upload(self):
        # Verify partial_ids path works end-to-end on real libtorrent transfer too.
        self.stage_piece(0)
        receiver = Receiver(self.root / "rx")
        try:
            res = hot.feed(
                receiver,
                HASH,
                RAW,
                [JOBS[0]],
                self.stage,
                self.work,
                timeout=8,
                receiver_port=receiver.session.listen_port(),
                partial_ids={0},
            )
            self.assertEqual(res, [0])
            self.assertEqual(res.served_ids, [0])
        finally:
            receiver.close()


if __name__ == "__main__":
    unittest.main()
