import io
import json
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path

import security


class TestSecurity(unittest.TestCase):
    def test_reject_unsafe_oci_entries(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ("../outside", "/abs", "blobs/sha256/"+"z"*64, "index.json"):
                with tarfile.open(root/"bad.tar", "w") as archive:
                    item = tarfile.TarInfo(name)
                    item.size = 2
                    archive.addfile(item, io.BytesIO(b"{}"))
                    archive.addfile(item, io.BytesIO(b"{}"))
                with self.assertRaises(ValueError):
                    security.layout(root/"bad.tar", root)
            self.assertFalse((root/"outside").exists())

    def test_approved_vulnerability_sources(self):
        for url in ("https://vuln.go.dev", "https://storage.googleapis.com/go-vulndb"):
            self.assertEqual(security.govuln_command(url), ["govulncheck", "-db", url])
        for url in ("file:///empty", "http://vuln.go.dev", "", "https://vuln.go.dev.invalid"):
            with self.assertRaises(ValueError):
                security.govuln_command(url)

    def test_scan_policy(self):
        clean = {"Results": [{"Packages": [{"Name": "pkg"}], "Licenses": [{"Severity": "LOW", "Name": "MIT"}]}]}
        security.inspect(clean, True)
        for field, record in (("Secrets", {}), ("Vulnerabilities", {"Severity": "HIGH"}),
                              ("Licenses", {"Severity": "UNKNOWN"}), ("Licenses", {"Name": "GPL", "Severity": "HIGH"})):
            result = json.loads(json.dumps(clean))
            result["Results"][0].setdefault(field, []).append(record)
            with self.assertRaises(ValueError):
                security.inspect(result, True)
        for bad in ({}, {"Results":[]}, {"Results":[{"Packages":[{}]}]}):
            with self.assertRaises(ValueError):
                security.inspect(bad, True)

    def test_signature_and_rollback(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            private, public = root/"private", root/"public"
            subprocess.run(["openssl", "genpkey", "-algorithm", "EC", "-pkeyopt",
                            "ec_paramgen_curve:P-256", "-out", private], check=True, timeout=10)
            private.chmod(0o600)
            subprocess.run(["openssl", "pkey", "-in", private, "-pubout", "-out", public], check=True, timeout=10)
            body = root/"image"
            body.write_bytes(b"first")
            manifest = root/"manifest"
            security.sign([body], manifest, private, public)
            security.verify([body], manifest, public)
            body.write_bytes(b"changed")
            with self.assertRaises(ValueError):
                security.verify([body], manifest, public)
            manifest.write_text("altered")
            with self.assertRaises(subprocess.CalledProcessError):
                security.verify([body], manifest, public)
            private.chmod(0o640)
            with self.assertRaises(ValueError):
                security.sign([body], root/"other", private, public)

    def test_verified_release_layouts(self):
        import os
        for programs, versioned in ((3, False), (4, False), (4, True)):
            with self.subTest(programs=programs, versioned=versioned), tempfile.TemporaryDirectory() as tmp:
                previous = os.getcwd()
                try:
                    os.chdir(tmp)
                    private, public = Path("key"), Path("pub")
                    subprocess.run(["openssl", "genpkey", "-algorithm", "EC", "-pkeyopt",
                                    "ec_paramgen_curve:P-256", "-out", private], check=True, timeout=10)
                    private.chmod(0o600)
                    subprocess.run(["openssl", "pkey", "-in", private, "-pubout", "-out", public], check=True, timeout=10)
                    output = Path("dist/signed")
                    files = security.payload(output, security.PROGRAMS[:programs])
                    self.assertEqual(len(files), 13+2*programs)
                    for f in files:
                        f.parent.mkdir(parents=True, exist_ok=True)
                        f.write_text("content-"+f.name)
                    if versioned:
                        files.append(output/"layout")
                        files[-1].write_text(security.LAYOUT)
                    security.sign(files, output/"SHA256SUMS", private, public)
                    security.verify_release(output, public)
                    extra = Path("dist/linux-arm64/extra")
                    extra.write_text("extra")
                    with self.assertRaises(ValueError):
                        security.verify_release(output, public)
                    extra.unlink()
                    files[0].write_text("tampered")
                    with self.assertRaises(ValueError):
                        security.verify_release(output, public)
                    files[0].unlink()
                    with self.assertRaises(ValueError):
                        security.verify_release(output, public)
                finally:
                    os.chdir(previous)
