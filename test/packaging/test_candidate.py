from pathlib import Path
import tempfile
import unittest

import candidate


class TestCandidate(unittest.TestCase):
    def test_snapshot_pins_names_and_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, dst = Path(tmp).resolve()/"repo", Path(tmp).resolve()/"copy"
            root.mkdir()
            dst.mkdir()
            (root/"src").mkdir()
            path = root/"src/a.go"
            path.write_bytes(b"original")
            paths = ["src/a.go"]
            original = candidate.snapshot(root, paths, dst)
            self.assertEqual(candidate.snapshot(dst, paths), original)
            path.write_bytes(b"changed")
            self.assertNotEqual(candidate.snapshot(root, paths), original)
            self.assertEqual((dst/"src/a.go").read_bytes(), b"original")
            (root/"alias").symlink_to("src", target_is_directory=True)
            (root/"link").symlink_to("src/a.go")
            for relative in ("alias/a.go", "link", "src", "../copy/src/a.go", "/etc/hosts",
                             ".git/config", "dist/file", "file\nname"):
                with self.assertRaises(ValueError, msg=relative):
                    candidate.snapshot(root, [relative])
