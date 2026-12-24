import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import baidu_deadseed_rescue as cli
from test_book_source import H, part, response


class CompleteCopyCLI(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dest = Path(tmp.name) / "book"
        self.book = part(b"complete")
        name = cli.bd.book(self.book)
        cfg = dict(
            username="test", password="test", allowed_hashes=[H], torrent_files={H: "demo.torrent"}
        )
        for context in [
            patch.object(cli.bd, "settings", return_value=cfg),
            patch.object(cli.supply, "metadata", return_value=(None, [self.book])),
            patch.object(
                cli.supply.SupplyManager,
                "discover",
                return_value={name: dict(base=cli.bd.ROOT + H, filename=name)},
            ),
        ]:
            context.start()
            self.addCleanup(context.stop)

    def test_complete_only_and_no_clobber(self):
        with patch.object(cli.bd, "direct") as op:
            op.return_value.open.return_value = response(b"complete")
            self.assertEqual(cli.pull(H, 0, self.dest), 8)
            self.assertEqual(self.dest.read_bytes(), b"complete")
            self.assertEqual(self.dest.stat().st_mode & 0o777, 0o600)
            with self.assertRaises(FileExistsError):
                cli.pull(H, 0, self.dest)
            request = op.return_value.open.call_args.args[0]
            self.assertFalse(request.has_header("Range"))
            op.return_value.open.assert_called_once()

    def test_bad_digest_leaves_no_output(self):
        with patch.object(cli.bd, "direct") as op:
            op.return_value.open.return_value = response(b"wrong!!!")
            with self.assertRaises(ValueError):
                cli.pull(H, 0, self.dest)
        self.assertFalse(self.dest.exists())

    def test_invalid_hash_or_index_never_fetches(self):
        with patch.object(cli.bd, "direct") as op:
            with self.assertRaises(PermissionError):
                cli.pull("b" * 40, 0, self.dest)
            with self.assertRaises(ValueError):
                cli.pull(H, -1, self.dest)
            op.assert_not_called()

    def test_notify_only(self):
        with (
            patch.object(cli.supply, "request_refresh") as notify,
            patch.object(cli, "pull") as pull,
            patch("builtins.print"),
        ):
            cli.main(["--btih", H, "--notify-supply"])
            notify.assert_called_once_with(H)
            pull.assert_not_called()
