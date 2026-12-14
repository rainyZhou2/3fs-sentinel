import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

class TestVolume(unittest.TestCase):
    def test_handshake_and_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            args = [sys.executable, str(Path(__file__).with_name("rwx.py")), directory, "0123456789abcdef", "--timeout", "6"]
            with subprocess.Popen(args+["writer"]) as writer:
                subprocess.run(args+["reader"], timeout=10, check=True)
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
