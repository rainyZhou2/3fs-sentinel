import argparse
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import assemble


class AssemblyTest(unittest.TestCase):
    def test_rejects_tags_and_malformed_pins(self):
        for ref in ("", "example.org/client:latest", "example.org/client@sha256:123", "../x", "--build-arg"):
            with self.assertRaises(argparse.ArgumentTypeError):
                assemble.pinned(ref)

    def test_pinned_local_output(self):
        controller = "registry.example.org/3fs/controller@sha256:" + "a" * 64
        client = "registry.example.org/approved/fdb-client@sha256:" + "b" * 64
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "bundle.oci.tar"
            args = ["--controller", controller, "--client", client, "--arch", "amd64", "--output", str(output)]

            def build(argv, *, input, cwd, timeout, check):
                self.assertIn("CONTROLLER_IMAGE=" + controller, argv)
                self.assertIn("CLIENT_IMAGE=" + client, argv)
                self.assertIn("--network=none", argv)
                self.assertIn("--provenance=false", argv)
                self.assertIn("--platform=linux/amd64", argv)
                self.assertIn("--output=type=oci,dest=image.tar", argv)
                self.assertEqual(argv[-1], "-")
                self.assertTrue(check and 0 < timeout <= 600)
                self.assertIn(b"USER 65532:65532", input)
                self.assertIn(b'RUN ["/usr/bin/fdbcli", "--version"]', input)
                self.assertIn(b'ENTRYPOINT ["/3fsrfd"]', input)
                self.assertNotIn(b"fdb.cluster", input)
                (Path(cwd) / "image.tar").write_bytes(b"local fixture")

            with patch("assemble.subprocess.run", side_effect=subprocess.CalledProcessError(1, "build")):
                with self.assertRaises(subprocess.CalledProcessError):
                    assemble.main(args)
                self.assertFalse(output.exists())
            with patch("assemble.subprocess.run"):
                with self.assertRaises(ValueError):
                    assemble.main(args)
                self.assertFalse(output.exists())
            with patch("assemble.subprocess.run", side_effect=build):
                assemble.main(args)
                self.assertEqual(output.read_bytes(), b"local fixture")
