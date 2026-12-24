"""Offline tests: serialized worker, disposable roots, no SSH, DAV or qB."""

import hashlib
import http.client
import io
import json
import tempfile
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pikpak_supplement as ps
from tools import relay_batch as batch
import relay_urgent as urgent


H = "a" * 40
FAKE_DAV = '''
import io

class FakeDAV:
    def open(self, req, timeout):
        assert req.get_header("Authorization") == "offline"
        assert req.get_header("Accept-encoding") == "identity"
        prefix = "https://dav.mypikpak.com/My%20Pack/test/"
        assert req.full_url.startswith(prefix)
        data = {"a": b"xxab", "b": b"c", "c": b"deyy"}[req.full_url[len(prefix):]]
        span = req.get_header("Range")
        headers = {}
        if span:
            start, end = map(int, span.split("=")[1].split("-"))
            headers["Content-Range"] = f"bytes {start}-{end}/{len(data)}"
            data = data[start:end+1]
        headers["Content-Length"] = str(len(data))
        response = io.BytesIO(data)
        response.status = 206 if span else 200
        response.headers = headers
        return response

def build_webdav_opener(proxy):
    return FakeDAV()
PullStats.backoff = lambda self, delay: None
'''


def piece(i, data, parts):
    return dict(piece=i, length=len(data), digest=hashlib.sha1(data).hexdigest(), parts=parts)


class Worker(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.base = Path(directory.name)
        self.root = self.base / "data/.incomplete/root"
        self.root.mkdir(parents=True)
        source = self.base / "offline.py"
        source.write_text(Path(ps.__file__).read_text() + FAKE_DAV)
        config = patch.multiple(ps, PIKPAK_DIR=self.base, DATA_DIR=self.base / "data", DEFAULT_WEBDAV_URL="https://dav.mypikpak.com", __file__=str(source))
        config.start()
        self.addCleanup(config.stop)
        self.files = [dict(index=i, name="root/" + name, size=size)
                      for i, (name, size) in enumerate(zip("abc", (4, 1, 4)))]
        a, b, c = self.files
        self.job = piece(1, b"abcde", [dict(a, offset=2, length=2), dict(b, offset=0, length=1),
                                       dict(c, offset=0, length=2)])
        self.out = urgent.sidecar(H, self.job)
        self.options = dict(auth="offline", folder="/My Pack/test", batch_id="ab12", limit=5)

    def ranges(self, jobs=None, **opts):
        return batch.run("local", "ranges", H, self.files, ranges=jobs if jobs is not None else [self.job],
                         **{**self.options, **opts})

    def merge(self, jobs=None, states=None):
        return batch.run("local", "patch", H, self.files, content_root=self.root,
                         ranges=jobs or [self.job], states=states or [2, 0, 2])

    def test_cross_file_cache_patch_and_discard(self):
        first = self.ranges()
        self.assertEqual(first["verified"], [self.job])
        self.assertEqual(first["pulled"], 5)
        self.assertEqual(first["network"]["http"], {"206": 3})
        self.assertEqual(self.out.read_bytes(), b"abcde")
        self.assertEqual(self.ranges()["network"]["attempts"], 0)
        self.assertEqual(self.ranges(batch_id="22", limit=0)["pulled"], 0)
        a, b, c = (self.root / name for name in "abc")
        a.write_bytes(b"XX00")
        c.write_bytes(b"deYY")
        before = c.stat().st_ino
        self.assertEqual(self.merge(states=[0, 2]), dict(patched=0, patched_ids=[]))
        self.assertFalse(b.exists())
        self.assertEqual(self.merge(), dict(patched=1, patched_ids=[1]))
        self.assertEqual([x.read_bytes() for x in (a, b, c)], [b"XXab", b"c", b"deYY"])
        self.assertEqual(c.stat().st_ino, before)
        self.assertEqual(self.merge()["patched_ids"], [])
        self.assertTrue(self.out.exists())
        batch.run("local", "discard", H, ranges=[self.job])
        self.assertFalse(self.out.exists())
        result = self.ranges()
        self.assertEqual((result["failed"], result["pulled"], result["network"]["attempts"]), (1, 5, 0))

    def test_hash_failure_and_cross_mode_absolute_cap(self):
        bad = dict(self.job, digest="1" * 40)
        result = self.ranges([bad], limit=11)
        self.assertEqual((result["pulled"], result["failed"], result["verified"]), (10, 1, []))
        self.assertFalse(self.out.exists())
        opts = dict(self.options, limit=11)
        result = batch.run("local", "pull", H, self.files, **opts)
        self.assertEqual((result["pulled"], result["ready"]), (11, [1]))
        self.assertEqual(len(result["errors"]), 2)
        cached = batch.run("local", "pull", H, self.files, **dict(opts, batch_id="b", limit=0))
        self.assertEqual((cached["pulled"], cached["ready"]), (0, [1]))
        self.assertEqual(self.ranges(limit=11)["pulled"], 11)

    def test_parallel_workers_share_one_cap(self):
        with ThreadPoolExecutor(max_workers=3) as pool:
            results = list(pool.map(lambda _: self.ranges(), range(3)))
        self.assertEqual(sum(r["network"]["read_bytes"] for r in results), 5)
        self.assertTrue(all(r["pulled"] == 5 and not r["failed"] for r in results))

    def test_corrupt_second_job_does_not_publish_first(self):
        self.ranges()
        last = dict(self.files[2], offset=2, piece=2, length=2, digest=hashlib.sha1(b"yy").hexdigest())
        last_path = urgent.sidecar(H, last)
        last_path.write_bytes(b"no")
        with self.assertRaises(RuntimeError):
            self.merge([self.job, last], [2, 1, 0])
        self.assertFalse(list(self.root.iterdir()))
        self.assertEqual(self.ranges([last], batch_id="bc")["verified"], [last])
        self.assertEqual(self.merge([self.job, last], [2, 1, 0])["patched_ids"], [1, 2])
        self.assertEqual((self.root / "c").read_bytes(), b"deyy")

    def test_invalid_selection_and_paths(self):
        self.ranges()
        for changes in (dict(offset=-1), dict(offset=3), dict(size=5), dict(length=0),
                        dict(index=True), dict(name="../a")):
            parts = list(self.job["parts"])
            parts[0] = dict(parts[0], **changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                batch.validate_ranges(dict(op="ranges", items=self.files, ranges=[dict(self.job, parts=parts)]))
        with self.assertRaises(RuntimeError):
            self.merge(states=[0])
        with self.assertRaises(RuntimeError):
            self.merge([self.job, dict(self.job, piece=2)])
        with self.assertRaises(RuntimeError):
            self.ranges(batch_id="../bad")
        target = self.base / "outside"
        target.write_bytes(b"safe")
        (self.root / "c").symlink_to(target)
        with self.assertRaises(RuntimeError):
            self.merge()
        self.assertEqual(target.read_bytes(), b"safe")
        self.assertFalse((self.root / "a").exists())

    def test_sparse_file_and_remote_floor(self):
        self.files[0]["size"] = 128 * ps.MIB
        p = dict(self.files[0], offset=64 * ps.MIB, length=1)
        job = piece(1, b"z", [p])
        self.out.parent.mkdir(parents=True)
        self.out.write_bytes(b"z")
        dst = self.root / "a"
        dst.write_bytes(b"keep")
        with dst.open("r+b") as fp:
            fp.truncate(p["size"])
        opts = dict(op="patch", hash=H, items=self.files, ranges=[job], states=[2, 0], remote=True,
                    staging=str(self.out.parent.parent), base=str(self.root.parent), torrent_root="root")
        with patch("shutil.disk_usage", return_value=SimpleNamespace(free=50 * ps.GIB)):
            with self.assertRaisesRegex(RuntimeError, "reserve"):
                batch.worker(opts, {})
        self.assertEqual(self.merge([job])["patched_ids"], [1])
        with dst.open("rb") as fp:
            self.assertEqual(fp.read(4), b"keep")
            fp.seek(p["offset"])
            self.assertEqual(fp.read(1), b"z")
        self.assertLess(dst.stat().st_blocks * 512, ps.MIB)

    def test_short_reads_and_retries(self):
        class Broken(io.BytesIO):
            def read(self, n):
                raise http.client.IncompleteRead(b"x")

        responses = iter([Broken(), io.BytesIO(b"xx"), io.BytesIO(b"xxab")])

        def respond(req, timeout):
            resp = next(responses)
            resp.status, resp.headers = 200, {"Content-Length": "4"}
            return resp

        opts = dict(self.options, op="pull", hash=H, items=self.files[:1], remote=False, limit=7,
                    staging=str(self.out.parent.parent), base=str(self.root.parent))
        with patch.object(ps, "build_webdav_opener", return_value=SimpleNamespace(open=respond)), \
                patch.object(ps.PullStats, "backoff"):
            result = batch.worker(opts, vars(ps))
        self.assertEqual((result["pulled"], result["ready"]), (7, [0]))
        self.assertEqual(result["network"]["attempts"], 3)
        self.assertEqual(self.ranges(limit=7)["pulled"], 7)

    def test_interrupted_read_reservation_is_not_spendable(self):
        self.out.parent.mkdir(parents=True)
        (self.out.parent / ".meter-ab12").write_text(json.dumps(dict(pulled=1, pending=2)))
        result = self.ranges(limit=7)
        self.assertEqual((result["pulled"], result["network"]["uncertain_bytes"]), (1, 2))
        self.assertEqual(result["network"]["attempts"], 0)

    def test_redirect(self):
        handler = ps.CrossHostSafeRedirectHandler()
        req = urllib.request.Request(ps.DEFAULT_WEBDAV_URL, headers={"Authorization": "offline", "Range": "bytes=0-1"})
        for url in ("https://cdn.invalid/x", ps.DEFAULT_WEBDAV_URL + ":8443/x"):
            redirected = handler.redirect_request(req, None, 302, "", {}, url)
            self.assertFalse(redirected.has_header("Authorization"))
            self.assertEqual(redirected.get_header("Range"), "bytes=0-1")
        with self.assertRaises(urllib.error.HTTPError) as error:
            handler.redirect_request(req, None, 302, "", {}, "http://dav.mypikpak.com/x")
        error.exception.close()
