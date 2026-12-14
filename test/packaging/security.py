"""Local, fail-closed checks for the release archives. Never publishes an image."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tempfile

from verify_oci import verify as verify_oci

DIST = Path("dist")
ARCHES = ("amd64", "arm64")
PROGRAMS = ("3fsrfd", "3fsrctl", "3fsrf-admin-gateway", "3fsrf-collector")
LAYOUT = "3fsrf-release/v2\n"
TRIVY = ["trivy", "--disable-telemetry", "--skip-version-check"]


def build_env():
    env = dict(os.environ, GOWORK="off", PYTHONDONTWRITEBYTECODE="1")
    for key in ("MAKEFLAGS", "MFLAGS", "GNUMAKEFLAGS", "MAKEOVERRIDES", "MAKEFILES", "MAKELEVEL"):
        env.pop(key, None)
    return env


def run(*args, capture=False):
    return subprocess.run(args, timeout=480, check=True, stdin=subprocess.DEVNULL,
                          env=build_env() if args[0] == "make" else None,
                          stdout=subprocess.PIPE if capture else None, stderr=subprocess.PIPE if capture else None, text=True).stdout


def layout(source, root):
    # Trivy reads a directory for OCI layouts. Never extract link or device entries.
    with tarfile.open(source, "r:") as archive:
        size = 0
        for i, entry in enumerate(archive):
            size += entry.size
            if i >= 32 or size > 512 << 20:
                raise ValueError("unexpected archive size")
            if entry.isdir() and entry.name in ("blobs", "blobs/sha256"):
                continue
            if not entry.isfile() or not re.fullmatch(r"index\.json|oci-layout|blobs/sha256/[0-9a-f]{64}", entry.name):
                raise ValueError("unexpected OCI entry")
            target = root / entry.name
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.exists():
                raise ValueError("duplicate entry")
            with archive.extractfile(entry) as src, target.open("xb") as out:
                shutil.copyfileobj(src, out)


def inspect(doc, require_licenses):
    results = doc.get("Results") or []
    if not any(r.get("Packages") for r in results):
        raise ValueError("no package inventory")
    licenses = [item for r in results for item in r.get("Licenses", [])]
    if require_licenses and not licenses:
        raise ValueError("no license evidence")
    for item in licenses:
        if not item.get("Name") or item.get("Severity") not in ("LOW", "MEDIUM"):
            raise ValueError("license needs review")
    for result in results:
        if result.get("Secrets"):
            raise ValueError("secret finding, inspect restricted scanner output")
        for issue in result.get("Vulnerabilities", []):
            if issue.get("Severity") not in ("LOW", "MEDIUM"):
                raise ValueError("vulnerability needs review")


def inventory(paths):
    rows = []
    for path in sorted(paths, key=lambda p: (p.name, p.parent.name)):
        if not path.is_file() or path.is_symlink() or not path.stat().st_size:
            raise ValueError("missing, empty or unsafe release input")
        sha = hashlib.sha256()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1 << 20), b""):
                sha.update(chunk)
        label = path.as_posix() if path.parent in (DIST, DIST/"linux-amd64", DIST/"linux-arm64") else "reports/"+path.name
        rows.append(f"{sha.hexdigest()}  {label}\n")
    return "".join(rows).encode()


def verify(files, manifest, public):
    run("openssl", "dgst", "-sha256", "-verify", public, "-signature", str(manifest)+".sig", manifest,
        capture=True)
    if inventory(files) != manifest.read_bytes():
        raise ValueError("signed inventory mismatch")


def sign(files, manifest, private, public):
    if not private.is_file() or private.is_symlink() or private.stat().st_mode & 0o077:
        raise ValueError("expected a protected private key")
    with manifest.open("xb") as stream:
        stream.write(inventory(files))
    with Path(str(manifest)+".sig").open("xb") as signature:
        subprocess.run(["openssl", "dgst", "-sha256", "-sign", private, manifest], timeout=30,
                       check=True, stdin=subprocess.DEVNULL, stdout=signature)
    verify(files, manifest, public)


def scan(target, name, args, output, licenses=False):
    with tempfile.TemporaryDirectory() as scratch:
        report = Path(scratch) / "findings.json"
        # Raw scanner output can contain snippets and must never enter a signed bundle.
        run(*TRIVY, target, "--offline-scan", "--no-progress", "--timeout", "6m", "--list-all-pkgs", "--scanners",
            "secret,license" if licenses else "secret,vuln", "--format", "json", "--output", report,
            *args)
        doc = json.loads(report.read_bytes())
        inspect(doc, licenses)
        counts = {field: sum(len(r.get(field, [])) for r in doc["Results"])
                  for field in ("Packages", "Secrets", "Licenses" if licenses else "Vulnerabilities")}
        (output / (name+".json")).write_text(json.dumps(counts, sort_keys=True)+"\n")


def payload(output, programs=PROGRAMS, dist=DIST):
    files = [output/"source.json", output/"commit", output/"toolchain"]
    for arch in ARCHES:
        files.append(dist/f"3fsrfd-{arch}.oci.tar")
        files.extend(dist/f"linux-{arch}"/name for name in programs)
        for kind in ("image", "binaries"):
            files.extend(output/f"{arch}-{kind}.{ext}" for ext in ("cdx.json", "json"))
    return files


def require_tree(root, files):
    # Check every directory explicitly. Do not follow links or descend into extra subtrees.
    children = {}
    root = root.absolute()
    for path in files:
        path = path.absolute()
        if not path.is_relative_to(root):
            raise ValueError("payload path outside release directory")
        while path != root:
            children.setdefault(path.parent, set()).add(path.name)
            path = path.parent
    for parent, names in sorted(children.items(), key=lambda item: len(item[0].parts)):
        if parent.is_symlink() or not parent.is_dir():
            raise ValueError("unsafe release directory")
        for child in parent.iterdir():
            if child.name not in names or child.is_symlink():
                raise ValueError("unexpected release entry")
            names.remove(child.name)
        if names:
            raise ValueError("incomplete release layout")
    for path in files:
        if not path.is_file() or path.stat().st_size == 0:
            raise ValueError("missing or empty release file")


def verify_release(output, public):
    if output.parent != DIST or output.is_symlink() or DIST.is_symlink():
        raise ValueError("expected isolated release under dist")
    manifest = output / "SHA256SUMS"
    signature = output / "SHA256SUMS.sig"
    for path in (manifest, signature):
        if path.is_symlink() or not path.is_file() or not 0 < path.stat().st_size <= 65536:
            raise ValueError("missing or invalid signed inventory")
    signed = manifest.read_bytes()
    subprocess.run(["openssl", "dgst", "-sha256", "-verify", public, "-signature", signature],
                   input=signed, check=True, capture_output=True, timeout=30)
    # The authenticated manifest chooses between the three exact historical sets.
    names = [row[66:] for row in signed.decode("ascii").splitlines()]
    for programs, versioned in ((PROGRAMS, True), (PROGRAMS, False), (PROGRAMS[:-1], False)):
        files = payload(output, programs)
        if versioned:
            files.append(output / "layout")
        expected = [("reports/"+f.name if f.parent == output else f.as_posix()) for f in files]
        if sorted(names) != sorted(expected):
            continue
        require_tree(DIST, [*files, manifest, signature])
        if versioned and (output/"layout").read_bytes() != LAYOUT.encode():
            raise ValueError("unsupported release layout")
        if inventory(files) != signed or manifest.read_bytes() != signed:
            raise ValueError("signed inventory mismatch")
        return
    raise ValueError("unrecognized signed payload set")


def commit():
    if run("git", "status", "--porcelain", "--untracked-files=all", capture=True).strip():
        raise ValueError("signing requires a clean checkout")
    return run("git", "rev-parse", "HEAD", capture=True)


def govuln_command(database):
    if database not in ("https://vuln.go.dev", "https://storage.googleapis.com/go-vulndb"):
        raise ValueError("unsupported Go vulnerability database")
    return ["govulncheck", "-db", database]


def check_trivy():
    version = run("trivy", "--version", capture=True)
    if "Version: 0.74.0" not in version.splitlines():
        raise ValueError("expected Trivy 0.74.0")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("source", "sbom", "check", "sign", "verify"))
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    output = args.output
    if args.mode == "verify":
        verify_release(output, Path(os.environ["VERIFY_PUBLIC_KEY"]))
        return
    signing = args.mode == "sign"
    revision = commit() if signing else "local-unreleased\n"
    check_trivy()
    if signing:
        if not all(os.environ.get(key) for key in ("SIGNING_KEY", "VERIFY_PUBLIC_KEY")):
            raise ValueError("signing requires both key paths")
        for arch in ARCHES:
            run("make", "oci", "ARCH="+arch)
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists() or output.is_symlink():
        raise ValueError("use a new output directory")
    binaries = [f for f in payload(output) if f.parent != output]
    initial = inventory(binaries) if args.mode != "source" else None
    with tempfile.TemporaryDirectory(dir=output.parent) as parent:
        stage = Path(parent)/"verified"
        stage.mkdir()
        vuln_version = ""
        if args.mode != "sbom":
            command = govuln_command(os.environ.get("GOVULNDB", "https://vuln.go.dev"))
            vuln_version = run(*command, "-version", capture=True)
            if ("Scanner: govulncheck@v1.8.0" not in vuln_version.splitlines()
                    or not any(row.startswith("DB updated: ") for row in vuln_version.splitlines())):
                raise ValueError("expected govulncheck v1.8.0 with database metadata")
            run(*command, "./...")
            scan("fs", "source", ["--license-full", "--skip-dirs", ".git", "--skip-dirs", "bin",
                                   "--skip-dirs", "dist", "."], stage, True)
        if args.mode != "source":
            for arch in ARCHES:
                with tempfile.TemporaryDirectory() as temp:
                    layout(DIST/f"3fsrfd-{arch}.oci.tar", Path(temp))
                    verify_oci(arch)
                    for kind, target, inputs in (("binaries", "rootfs", [DIST/f"linux-{arch}"]),
                                                  ("image", "image", ["--input", temp])):
                        name = arch+"-"+kind
                        sbom = stage/(name+".cdx.json")
                        run(*TRIVY, target, "--offline-scan", "--format", "cyclonedx", "--output", sbom, *inputs)
                        if not json.loads(sbom.read_bytes()).get("components"):
                            raise ValueError("empty SBOM")
                        if args.mode != "sbom":
                            scan(target, name, inputs, stage)
        (stage/"commit").write_text(revision)
        (stage/"toolchain").write_text(run("go", "version", capture=True)+run("trivy", "--version", capture=True)+vuln_version)
        if initial is not None and inventory(binaries) != initial:
            raise ValueError("archive changed during scan")
        if signing:
            if commit() != revision:
                raise ValueError("source changed during verification")
            # Sign stable relative names inside the output directory before atomic publication.
            (stage/"layout").write_text(LAYOUT)
            files = [*payload(stage), stage/"layout"]
            require_tree(DIST, files)
            sign(files, stage/"SHA256SUMS", Path(os.environ["SIGNING_KEY"]), Path(os.environ["VERIFY_PUBLIC_KEY"]))
        stage.rename(output)


if __name__ == "__main__":
    os.umask(0o077)
    main()
