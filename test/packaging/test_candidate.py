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

    def test_candidate_rejects_ignored_make_errors(self):
        import os
        import subprocess
        from unittest.mock import patch
        makefile = Path(__file__).resolve().parents[2]/"Makefile"
        with tempfile.TemporaryDirectory() as tmp:
            result = subprocess.run(["make", "-i", "-f", str(makefile), "candidate"],
                                    cwd=tmp, capture_output=True, timeout=10)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(b"reject --ignore-errors", result.stderr)
            self.assertFalse((Path(tmp)/"dist").exists())
        with patch.dict(os.environ, MAKEFLAGS="i", MFLAGS="-i", GNUMAKEFLAGS="i", MAKEFILES="other"):
            self.assertTrue({"MAKEFLAGS", "MFLAGS", "GNUMAKEFLAGS", "MAKEFILES"}.isdisjoint(candidate.build_env()))

    def test_candidate_requires_complete_set_before_publish(self):
        import os
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as tmp:
            previous = os.getcwd()
            try:
                os.chdir(tmp)
                Path("Makefile").write_text("oci security:\n\t@mkdir -p dist\n")
                with patch.object(candidate, "sources", return_value=["Makefile"]):
                    with self.assertRaises(ValueError):
                        candidate.main()
                self.assertEqual(list(Path("dist").iterdir()), [])
            finally:
                os.chdir(previous)
