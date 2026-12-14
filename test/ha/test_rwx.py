import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

if __package__:
    from . import rwx
    from .check_rwx import verify
else:
    import rwx
    from check_rwx import verify


class TestVolume(unittest.TestCase):
    def test_handshake_and_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            args = [sys.executable, str(Path(__file__).with_name("rwx.py")), directory, "0123456789abcdef", "--timeout", "6"]
            with subprocess.Popen(args+["writer"], stdout=subprocess.DEVNULL) as writer:
                subprocess.run(args+["reader"], timeout=10, check=True, stdout=subprocess.DEVNULL)
                self.assertEqual(writer.wait(timeout=10), 0)
            self.assertFalse(list(Path(directory).iterdir()))

    def test_refuse_previous_session(self):
        with tempfile.TemporaryDirectory() as directory:
            run = "0123456789abcdef"
            path = Path(directory) / ("probe-"+run)
            path.mkdir()
            (path/"keep").touch()
            args = [sys.executable, str(Path(__file__).with_name("rwx.py")), directory, run, "writer"]
            self.assertNotEqual(subprocess.run(args, timeout=3, capture_output=True).returncode, 0)
            self.assertTrue((path/"keep").exists())

class TestBidirectional(unittest.TestCase):
    def test_two_distinct_publications_with_shared_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            args = [sys.executable, str(Path(__file__).with_name("rwx.py")), directory, "a"*32, "--timeout", "6"]
            with subprocess.Popen(args+["reader"], stdout=subprocess.PIPE) as peer:
                local = subprocess.run(args+["writer"], timeout=10, check=True, capture_output=True)
                remote, _ = peer.communicate(timeout=10)
                self.assertEqual(peer.returncode, 0)
            writer, reader = json.loads(local.stdout), json.loads(remote)
            self.assertEqual(writer["role"], "writer")
            self.assertEqual(reader["role"], "reader")
            self.assertEqual(writer["receipt"], reader["receipt"])
            self.assertEqual(len(set(writer["receipt"]["publications"])), 2)
            self.assertFalse(reader["crossNode"])
            self.assertFalse(any(Path(directory).iterdir()))

    def test_same_node_is_not_cross_node(self):
        session = "b"*32
        first = rwx.identity(session, "writer", "node-a", "1"*32)
        for name, boot in [("node-a", "2"*32), ("node-b", "1"*32)]:
            with self.assertRaises(ValueError):
                rwx.check_peer(first, rwx.identity(session, "reader", name, boot))
        peer = rwx.identity(session,"reader","node-b","2"*32)
        rwx.check_peer(first, peer)
        for change in ({"session":"c"*32}, {"role":"writer"}, {"boot":""}, {"nonce":"invalid"}):
            with self.assertRaises(ValueError):
                rwx.check_peer(first, {**peer, **change})

    def test_cross_node_evidence_not_optional(self):
        with tempfile.TemporaryDirectory() as directory:
            args = [sys.executable, str(Path(__file__).with_name("rwx.py")), directory, "b"*32, "writer", "--require-cross-node"]
            result = subprocess.run(args, timeout=3, capture_output=True)
            self.assertNotEqual(result.returncode,0)
            self.assertFalse(any(Path(directory).iterdir()))

    def test_reader_never_overwrites_existing_claim(self):
        with tempfile.TemporaryDirectory() as directory:
            session = "d"*32
            root = Path(directory) / ("probe-" + session)
            root.mkdir(mode=0o700)
            claim = root / "reader"
            claim.write_bytes(b"previous")
            args = [sys.executable, str(Path(__file__).with_name("rwx.py")), directory, session, "reader", "--timeout", "1"]
            self.assertNotEqual(subprocess.run(args, capture_output=True, timeout=3).returncode, 0)
            self.assertEqual(claim.read_bytes(), b"previous")

    def test_receipts_must_be_matched_and_cross_node(self):

        session = "a"*32
        receipt = {"session": session, "publications": ["1"*64, "2"*64],
                   "writer": rwx.identity(session,"writer","node-a","1"*32),
                   "reader": rwx.identity(session,"reader","node-b","2"*32)}
        a, b = ({"role": role, "session": session, "schema": "rwx/v1", "passed": True, "crossNode": True,
                 "receipt": receipt} for role in ("writer", "reader"))
        self.assertEqual(verify(session, a, b), session)
        for other in (a, {**b, "crossNode": False}, {**b, "passed": False},
                      {**b, "receipt": {**receipt, "publications": ["2"*64, "1"*64]}}):
            with self.assertRaises(ValueError):
                verify(session, a, other)
        with self.assertRaises(ValueError):
            verify("c"*32, a, b)
        receipt["reader"]["boot"] = receipt["writer"]["boot"]
        with self.assertRaises(ValueError):
            verify(session, a, b)

    def test_each_publication_parent_sync_failure_aborts(self):
        import os
        import time
        from unittest.mock import patch

        sync = os.fsync
        for turn in ("forward", "reverse"):
            for marker in ("ready", "published"):
                with self.subTest(turn=turn, marker=marker), tempfile.TemporaryDirectory() as directory:
                    root = Path(directory)
                    parent = root / turn
                    parent.mkdir()
                    lock = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
                    def fail_parent(fd):
                        if os.path.samestat(os.fstat(fd), parent.stat()) and (parent/marker).exists():
                            raise OSError("publication directory sync failed")
                        sync(fd)
                    try:
                        with patch.object(rwx.os, "fsync", side_effect=fail_parent):
                            with self.assertRaisesRegex(OSError, "publication directory sync failed"):
                                rwx.exchange(parent, lock, True, time.monotonic()+0.5)
                    finally:
                        os.close(lock)
