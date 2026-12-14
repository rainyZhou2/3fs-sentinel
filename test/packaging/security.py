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
TRIVY = ["trivy", "--disable-telemetry", "--skip-version-check"]


def run(*args, capture=False):
    return subprocess.run(args, timeout=480, check=True, stdin=subprocess.DEVNULL,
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


def payload(output):
    files = [output/"source.json", output/"commit", output/"toolchain"]
    for arch in ARCHES:
        files.append(DIST/f"3fsrfd-{arch}.oci.tar")
        files.extend(DIST/f"linux-{arch}"/name for name in ("3fsrfd", "3fsrctl", "3fsrf-admin-gateway", "3fsrf-collector"))
        for kind in ("image", "binaries"):
            files.extend(output/f"{arch}-{kind}.{ext}" for ext in ("cdx.json", "json"))
    return files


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
        verify(payload(output), output/"SHA256SUMS", Path(os.environ["VERIFY_PUBLIC_KEY"]))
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
            files = payload(stage)
            sign(files, stage/"SHA256SUMS", Path(os.environ["SIGNING_KEY"]), Path(os.environ["VERIFY_PUBLIC_KEY"]))
        stage.rename(output)


if __name__ == "__main__":
    os.umask(0o077)
    main()
