import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

from verify import verify


def archive(files, mode=0o555, uid=0):
    data = io.BytesIO()
    with tarfile.open(fileobj=data, mode="w") as output:
        for path, body in files.items():
            entry = tarfile.TarInfo(path)
            entry.mode, entry.uid, entry.gid, entry.size = mode, uid, uid, len(body)
            output.addfile(entry, io.BytesIO(body))
    return data.getvalue()


def image(path, layers, user="65532:65532", arch="amd64", corrupt=False):
    files = {"oci-layout": b'{"imageLayoutVersion":"1.0.0"}'}

    def store(body, kind):
        digest = hashlib.sha256(body).hexdigest()
        files["blobs/sha256/" + digest] = body
        return {"mediaType": "application/vnd.oci.image." + kind, "digest": "sha256:" + digest, "size": len(body)}

    descriptors = [store(layer, "layer.v1.tar") for layer in layers]
    config = {"architecture": arch, "os": "linux", "config": {"Entrypoint": ["/3fsrfd"], "User": user},
              "rootfs": {"type": "layers", "diff_ids": [d["digest"] for d in descriptors]}}
    manifest = {"schemaVersion": 2, "layers": descriptors, "config": store(json.dumps(config).encode(), "config.v1+json")}
    ref = store(json.dumps(manifest).encode(), "manifest.v1+json")
    files["index.json"] = json.dumps({"schemaVersion": 2, "manifests": [ref]}).encode()
    if corrupt:
        files["blobs/sha256/" + descriptors[-1]["digest"][7:]] = layers[-1][::-1]
    path.write_bytes(archive(files))
    return ref["digest"]


class TestOptionalImage(unittest.TestCase):
    def test_bound_layers_and_rollback(self):
        with tempfile.TemporaryDirectory() as tmp:
            base, client, assembled = (Path(tmp) / name for name in ("base", "client", "assembled"))
            previous = archive({"3fsrfd": b"old"})
            current = archive({"3fsrfd": b"current"})
            libraries = archive({"usr/lib/libfdb_c.so": b"client runtime"})
            binary = archive({"usr/bin/fdbcli": b"client executable"})
            base_digest = image(base, [archive({"3fsrfd": b"current"}, uid=65532)])
            client_digest = image(client, [libraries, binary])

            def check():
                return verify("amd64", base, base_digest, client, client_digest, assembled)

            good = [libraries, binary, current]
            for name, layers, options in (
                ("swapped controller", [libraries, binary, previous], {}),
                ("missing runtime", [binary, current], {}),
                ("reapplied client layer", good + [binary], {}),
                ("additional files", good + [archive({"etc/config": b"unexpected"})], {}),
                ("damaged layer", good, {"corrupt": True}),
                ("root", good, {"user": "0:0"}),
                ("architecture", good, {"arch": "arm64"}),
            ):
                with self.subTest(name=name), self.assertRaises(ValueError):
                    image(assembled, layers, **options)
                    check()
            expected = image(assembled, good)
            self.assertEqual(check()["assembledManifest"], expected)
            image(client, [binary])
            with self.assertRaises(ValueError):
                check()
            for files, mode in (({"usr/lib/lib.so": b"data"}, 0o555), ({"usr/bin/fdbcli": b"bad"}, 0o777)):
                layer = archive(files, mode)
                client_digest = image(client, [layer])
                image(assembled, [layer, current])
                with self.assertRaises(ValueError):
                    check()
            client_digest = image(client, [libraries, binary])
            base_digest = image(base, [archive({"3fsrfd": b"old"}, uid=65532)])
            expected = image(assembled, [libraries, binary, previous])
            self.assertEqual(check()["assembledManifest"], expected)
