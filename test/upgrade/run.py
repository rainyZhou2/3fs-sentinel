"""Replay the pinned pre-upgrade revision and the current source tree offline."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
BASE = "7af061bb5126630cead211f38ca3157d0f50b3ddbed25d7979429b78b1eb9def"


def run(*args, cwd=ROOT, code=0, timeout=60, **env):
    process = subprocess.run(args, cwd=cwd, stdin=subprocess.DEVNULL, capture_output=True,
                             timeout=timeout, text=True, env=dict(os.environ, **env))
    if process.returncode != code:
        raise RuntimeError(f"{Path(args[0]).name} exited {process.returncode}, expected {code}\n"
                           + (process.stdout + process.stderr)[-2048:])
    return process


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def build(source, work):
    work.mkdir()
    overlay = work / "overlay.json"
    target = source / "internal/controller/upgrade_matrix_test.go"
    require(not target.exists(), "controller test overlay collision")
    overlay.write_text(json.dumps({"Replace": {
        str(target): str(ROOT / "test/upgrade/testdata/controller_test.go")
    }}))
    for target, package in (("3fsrctl", "3fsrctl"), ("3fsrfd", "controller")):
        run("go", "build", "-mod=readonly", "-buildvcs=false", "-o", work / target,
            "./cmd/" + package, cwd=source, timeout=300)
    run("go", "test", "-mod=readonly", "-buildvcs=false", "-c", "-overlay", overlay,
        "-o", work / "reconcile.test", "./internal/controller", cwd=source, timeout=300)


def controller(source, work, evidence, step):
    process = run(work / "reconcile.test", "-test.run=^TestUpgradeMatrix$", "-test.v",
                  "-test.timeout=30s", cwd=source / "internal/controller",
                  MATRIX_INPUT=str(evidence), MATRIX_STEP=step)
    require("--- PASS: TestUpgradeMatrix " in process.stdout, "missing controller matrix result")


def replay(binary, evidence, state, same):
    plan = state["Plan"]
    objects = evidence / "artifacts/objects"
    snapshot = objects / plan["spec"]["snapshot"]["hash"]
    analysis = objects / plan["status"]["analysisArtifactHash"]
    result = run(binary, "plan", "replay", "--input", snapshot, "--analysis", analysis,
                 code=0 if same else 3)
    if same:
        require(json.loads(result.stdout) == {"hash": state["AnalysisHash"], "replay": "identical"},
                "CLI replay hash differs from controller")
    else:
        require(not result.stdout and "unsupported analysis parser or simulator" in result.stderr,
                "unexpected mixed-version rejection")


def preflight(binary, work):
    # No token is supplied, so startup must stop before looking up Kubernetes config.
    command = [binary, "--namespace=matrix", "--artifact-root", work, "--api-token-file", work / "absent-token"]
    client = work / "fdbcli"
    for case, data in (
        ("standard", None), ("missing", None),
        ("wrong", "#!/bin/sh\necho unrelated\n"),
        ("no-loader", "#!/missing-test-interpreter\n"),
        ("client", '#!/bin/sh\n[ "$#" = 1 ] && [ "$1" = --version ] || exit 2\n'
                   'echo "FoundationDB CLI synthetic"\n'),
        ("rollback", None),
    ):
        if data:
            client.write_text(data)
            client.chmod(0o500)
        args = [] if case in ("standard", "rollback") else ["--fdbcli", client]
        result = run(*command, *args, code=1, timeout=10)
        failed = case in ("missing", "wrong", "no-loader")
        require(("foundationdb startup preflight failed" in result.stderr) == failed
                and ("credential must be a protected file" in result.stderr) != failed
                and ("provider preflight completed" in result.stderr) == (case == "client"),
                "unexpected FDB preflight result for " + case)
        if data:
            client.unlink()


def crds(root):
    files = sorted((root / "config/crd/bases").glob("*.yaml"))
    require(len(files) == 3 and all(p.is_file() and not p.is_symlink() for p in files),
            "unexpected CRD inventory")
    return {p.name: p.read_bytes() for p in files}


def signed_archives(legacy, scratch):
    def keypair(prefix):
        private, public = scratch / prefix, scratch / (prefix + ".pub")
        run("openssl", "genpkey", "-algorithm", "EC", "-pkeyopt", "ec_paramgen_curve:P-256", "-out", private)
        run("openssl", "pkey", "-in", private, "-pubout", "-out", public)
        return private, public

    old_key, new_key = keypair("previous"), keypair("current")
    for layout, producer, key, untrusted in (
        ("legacy3", legacy, old_key, new_key),
        ("legacy4", legacy, old_key, new_key),
        ("v2", ROOT, new_key, old_key),
    ):
        work = scratch / layout
        work.mkdir()
        run(sys.executable, ROOT / "test/upgrade/testdata/sign.py",
            producer / "test/packaging", layout, *key, cwd=work)
        for reader in (legacy, ROOT):
            verify = (sys.executable, reader / "test/packaging/security.py", "verify", "dist/signed")
            run(*verify, cwd=work, VERIFY_PUBLIC_KEY=str(key[1]))
            run(*verify, cwd=work, VERIFY_PUBLIC_KEY=str(untrusted[1]), code=1)
        # An optional image cannot be added to an already signed layout.
        (work / "dist/3fsrfd-fdb-amd64.oci.tar").write_bytes(b"unexpected extra archive")
        result = run(*verify, cwd=work, VERIFY_PUBLIC_KEY=str(key[1]), code=1)
        require("unexpected release entry" in result.stderr, "signature layout rejection did not match")
        print(layout, "old and current readers verified / wrong key and unsigned image rejected")


def matrix(history, scratch):
    legacy = scratch / "legacy"
    legacy.mkdir()
    archive = scratch / "source.tar"
    run("git", "--no-replace-objects", "-C", history, "archive", "--format=tar", "-o", archive, BASE)
    run("tar", "-xf", archive, "-C", legacy)
    require(crds(legacy) == crds(ROOT), "CRD change requires an explicit migration matrix")
    signed_archives(legacy, scratch)
    versions = {
        "maintenance-v5": (legacy, scratch / "before"),
        "maintenance-v6": (ROOT, scratch / "after"),
    }
    for version, (source, work) in versions.items():
        build(source, work)
        preflight(work / "3fsrfd", work)
        print(version, "standard / missing / invalid / loader / FDB client / rollback preflight OK")
        evidence = work / "evidence"
        evidence.mkdir()
        controller(source, work, evidence, "produce")
        state = json.loads((evidence / "objects.json").read_bytes())
        require(state["Simulator"] == version, "unexpected simulator version")
    for producer, (_, origin) in versions.items():
        evidence = origin / "evidence"
        state = json.loads((evidence / "objects.json").read_bytes())
        for consumer, (source, work) in versions.items():
            same = producer == consumer
            replay(work / "3fsrctl", evidence, state, same)
            controller(source, work, evidence, "matching" if same else "mixed")
            controller(source, work, evidence, "rotated")
            print(producer, "->", consumer, "identical / approved" if same else "rejected / superseded",
                  "/ rotated key rejected / CRD fields retained")
    # Re-read the original state after the upgrade and rejection paths.
    source, work = versions["maintenance-v5"]
    evidence = work / "evidence"
    replay(work / "3fsrctl", evidence, json.loads((evidence / "objects.json").read_bytes()), True)
    controller(source, work, evidence, "matching")
    print("Original v5 state still replays after rollback")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--history", type=Path, default=ROOT, help="local Git checkout containing the pinned baseline")
    options = parser.parse_args()
    os.umask(0o077)
    os.environ.update(GOWORK="off", GOPROXY="off", GOFLAGS="", PYTHONDONTWRITEBYTECODE="1")
    with tempfile.TemporaryDirectory(prefix="3fsrf-upgrade-") as tmp:
        matrix(options.history.resolve(), Path(tmp).resolve())
