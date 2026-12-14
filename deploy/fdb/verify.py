"""Check an isolated optional OCI image against two pinned platform manifests."""

import argparse
import gzip
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import tarfile
import tempfile

from assemble import pinned


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def unique(items):
    result = dict(items)
    check(len(result) == len(items), "duplicate descriptor field")
    return result


def digest(stream, limit, output=None):
    sha = hashlib.sha256()
    for chunk in iter(lambda: stream.read(1 << 20), b""):
        limit -= len(chunk)
        check(limit >= 0, "image size limit exceeded")
        sha.update(chunk)
        if output is not None:
            output.write(chunk)
    return "sha256:" + sha.hexdigest()


def inspect_layer(stream, media, diff_id, role, remaining):
    # Never restore, follow, or execute files from an archive.
    with tempfile.TemporaryFile() as data:
        if media == "application/vnd.oci.image.layer.v1.tar+gzip":
            with gzip.GzipFile(fileobj=stream) as raw:
                actual = digest(raw, remaining, data)
        else:
            check(media == "application/vnd.oci.image.layer.v1.tar", "unsupported layer encoding")
            actual = digest(stream, remaining, data)
        check(actual == diff_id, "uncompressed layer digest mismatch")
        remaining -= data.tell()
        data.seek(0)
        program = None
        with tarfile.open(fileobj=data, mode="r:") as root:
            for index, member in enumerate(root):
                path = PurePosixPath(member.name)
                check(index < 100000 and not path.is_absolute() and ".." not in path.parts,
                      "unexpected layer structure")
                name = path.as_posix()
                if role == "client":
                    check(name not in (".wh..wh..opq", ".wh.usr", "usr/.wh..wh..opq", "usr/.wh.bin",
                                       "usr/bin/.wh..wh..opq", "usr/bin/.wh.fdbcli"), "ambiguous client overlay")
                    if name in ("usr", "usr/bin"):
                        check(member.isdir() and not member.mode & 0o022, "unsafe client directory")
                    if name != "usr/bin/fdbcli":
                        continue
                    execute = 0o100 if member.uid == 65532 else 0o010 if member.gid == 65532 else 0o001
                    check(not member.mode & 0o6022 and member.mode & execute, "unsafe client permissions")
                else:
                    owner = 65532 if role == "standard" else 0
                    check(name == "3fsrfd" and (member.uid, member.gid, member.mode) == (owner, owner, 0o555),
                          "unexpected controller layer")
                check(program is None and member.isfile() and member.size > 0, "invalid executable")
                with root.extractfile(member) as binary:
                    program = digest(binary, 512 << 20)
        return program, remaining


def inspect(path, arch, role, expected=None, client_layers=()):
    check(path.is_file() and not path.is_symlink() and path.stat().st_size <= 2 << 30, "unsafe OCI archive")
    with tarfile.open(path, "r:") as archive:
        files = {}
        for number, entry in enumerate(archive):
            check(number < 256, "too many OCI members")
            if entry.isdir() and entry.name in ("blobs", "blobs/sha256"):
                continue
            check(entry.isfile() and entry.name not in files and
                  re.fullmatch(r"index\.json|oci-layout|blobs/sha256/[0-9a-f]{64}", entry.name),
                  "invalid OCI member")
            files[entry.name] = entry

        def metadata(name):
            check(name in files and files[name].size <= 4 << 20, "missing or oversized OCI metadata")
            with archive.extractfile(files[name]) as stream:
                return json.load(stream, object_pairs_hook=unique)

        def blob(desc):
            pin = desc["digest"]
            check(re.fullmatch("sha256:[0-9a-f]{64}", pin), "invalid OCI digest")
            name = "blobs/sha256/" + pin[7:]
            check(name in files and type(desc["size"]) is int and files[name].size == desc["size"],
                  "missing blob or descriptor size mismatch")
            with archive.extractfile(files[name]) as stream:
                check(digest(stream, 2 << 30) == pin, "OCI blob digest mismatch")
            return name

        check(metadata("oci-layout")["imageLayoutVersion"] == "1.0.0", "unsupported OCI layout")
        index = metadata("index.json")
        check(index["schemaVersion"] == 2 and len(index["manifests"]) == 1, "expected one platform manifest")
        entry = index["manifests"][0]
        check(expected is None or entry["digest"] == expected, "unapproved platform manifest")
        check(entry["mediaType"] == "application/vnd.oci.image.manifest.v1+json", "expected OCI manifest")
        manifest = metadata(blob(entry))
        check(manifest["schemaVersion"] == 2 and 1 <= len(manifest["layers"]) <= 128, "invalid layer set")
        check(manifest["config"]["mediaType"] == "application/vnd.oci.image.config.v1+json", "invalid config type")
        config = metadata(blob(manifest["config"]))
        if "platform" in entry:
            check(entry["platform"]["architecture"] == arch and entry["platform"]["os"] == "linux",
                  "wrong index platform")
        check(config["os"] == "linux" and config["architecture"] == arch, "wrong platform")
        runtime = config["config"]
        if role != "client":
            check(runtime["User"] == "65532:65532" and runtime["Entrypoint"] == ["/3fsrfd"]
                  and not any(runtime.get(k) for k in ("Cmd", "OnBuild", "Healthcheck", "Volumes")),
                  "unexpected image startup configuration")
        layers = manifest["layers"]
        diff_ids = config["rootfs"]["diff_ids"]
        check(config["rootfs"]["type"] == "layers" and len(layers) == len(diff_ids), "inconsistent rootfs")
        check(layers[:len(client_layers)] == list(client_layers), "client runtime layers changed")
        check(sum(layer["size"] for layer in layers) <= 2 << 30, "compressed layer limit exceeded")
        program, remaining = None, 2 << 30
        for i, (desc, diff_id) in enumerate(zip(layers, diff_ids)):
            name = blob(desc)
            inherited = i < len(client_layers)
            with archive.extractfile(files[name]) as stream:
                part, remaining = inspect_layer(stream, desc["mediaType"], diff_id,
                                                "client" if inherited else role, remaining)
            if part is not None and not inherited:
                check(program is None, "multiple executable layers")
                program = part
        check(program is not None, "executable missing from image")
        return entry["digest"], layers, program


def verify(arch, controller_oci, controller_digest, client_oci, client_digest, assembled_oci):
    check(arch in ("amd64", "arm64"), "unsupported architecture")
    _, _, controller = inspect(controller_oci, arch, "standard", controller_digest)
    _, layers, client = inspect(client_oci, arch, "client", client_digest)
    result, _, packaged = inspect(assembled_oci, arch, "combined", client_layers=layers)
    check(controller == packaged, "controller differs from approved image")
    return {"arch": arch, "controllerManifest": controller_digest, "clientManifest": client_digest,
            "assembledManifest": result, "controllerSHA256": controller, "fdbcliSHA256": client}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arch", required=True, choices=("amd64", "arm64"))
    parser.add_argument("--controller", required=True, type=pinned)
    parser.add_argument("--client", required=True, type=pinned)
    for name in ("controller", "client", "assembled"):
        parser.add_argument("--" + name + "-oci", required=True, type=Path)
    args = parser.parse_args()
    print(json.dumps(verify(args.arch, args.controller_oci, args.controller.split("@")[1],
                            args.client_oci, args.client.split("@")[1], args.assembled_oci), sort_keys=True))
