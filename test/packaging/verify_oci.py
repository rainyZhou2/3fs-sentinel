import hashlib
import io
import json
from pathlib import Path
import sys
import tarfile


def sha256(stream):
    value = hashlib.sha256()
    for chunk in iter(lambda: stream.read(1 << 20), b""):
        value.update(chunk)
    return value.digest()


def verify(arch):
    if arch not in ("arm64", "amd64"):
        raise ValueError("unsupported architecture")
    with tarfile.open(f"dist/3fsrfd-{arch}.oci.tar") as archive:
        def blob(desc):
            algorithm, digest = desc["digest"].split(":")
            data = archive.extractfile(f"blobs/sha256/{digest}").read()
            if (algorithm != "sha256" or len(data) != desc["size"]
                    or hashlib.sha256(data).hexdigest() != digest):
                raise ValueError("invalid OCI descriptor")
            return data

        entry, = json.load(archive.extractfile("index.json"))["manifests"]
        manifest = json.loads(blob(entry))
        config = json.loads(blob(manifest["config"]))
        if config["os"] != "linux" or config["architecture"] != arch:
            raise ValueError("invalid image platform")
        runtime = config["config"]
        if runtime["User"] != "65532:65532" or runtime["Entrypoint"] != ["/3fsrfd"]:
            raise ValueError("unexpected user or entrypoint")
        layer, = manifest["layers"]
        with tarfile.open(fileobj=io.BytesIO(blob(layer))) as root:
            executable, = root.getmembers()
            if (executable.name != "3fsrfd" or not executable.isfile()
                    or (executable.uid, executable.gid, executable.mode) != (65532, 65532, 0o555)):
                raise ValueError("unexpected executable permissions or content")
            expected = Path(f"dist/linux-{arch}/3fsrfd")
            with expected.open("rb") as stream:
                if sha256(stream) != sha256(root.extractfile(executable)):
                    raise ValueError("packaged binary differs from local build")
        print(arch, entry["digest"])


if __name__ == "__main__":
    verify(sys.argv[1])
