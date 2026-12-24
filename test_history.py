import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pikpak_auto_relay as relay
import relay_policy as p
from test_policy import peer


class Audit(unittest.TestCase):
    def test_source_matching_rejects_different_infohash(self):
        h = "a" * 40
        row = {"name": "r_123.torrent", "catalog": "archive.gz", "magnet": "magnet:?xt=urn:btih:" + "b" * 40}
        self.assertEqual(relay.origin(h, {h: row})["magnet_source"], "derived_from_btih")
        row["magnet"] = "magnet:?xt=urn:btih:" + h + "&dn=r_123.torrent"
        self.assertEqual(relay.origin(h, {h: row})["magnet_link"], row["magnet"])

    def test_private_ip_survives_disconnect_and_end(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(relay, "PIKPAK_DIR", Path(tmp)):
            ip = "2409::abcd"
            a = dict(
                btih="c" * 40, name="r_123.torrent", started_ts=42, machines=["local"], torrent_size_bytes=1000
            )
            samples = {"local": {"port": peer(ip, 0.91)}}
            p.initialize(a, samples, 42)
            relay.record_high_peers(a, samples)
            relay.record_high_peers(a, {"local": {}})
            relay.record_high_peers(a, reason="放弃·没人等")
            path = next((Path(tmp) / "private_peers").glob("*.json"))
            record = relay.json.loads(path.read_text())
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertEqual(record["peers"][0]["ip"], ip)
            self.assertFalse(record["peers"][0]["online_at_last_poll"])
            self.assertEqual(record["status"], "放弃·没人等")
