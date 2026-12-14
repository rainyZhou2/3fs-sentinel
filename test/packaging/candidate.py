"""Build an unsigned local candidate in an isolated, content-pinned checkout."""
import hashlib
import os
from pathlib import Path
import shutil
import stat
import subprocess
import tempfile
import uuid

from security import ARCHES, build_env, payload, require_tree, run
from verify_oci import sha256


def sources():
    names = run("git", "ls-files", "-co", "--exclude-standard", "-z", capture=True)
    files = names.split("\0")[:-1]
    if not files or len(set(files)) != len(files):
        raise ValueError("empty or ambiguous checkout")
    return sorted(files)


def snapshot(root, paths, copy=None):
    entries = []
    for name in paths:
        rel = Path(name)
        if (not rel.parts or rel.is_absolute() or ".." in rel.parts or rel.parts[0] in (".git", "dist", "bin")
                or not name.isprintable() or "\\" in name):
            raise ValueError("unsafe input name")
        path = root / rel
        if path.resolve() != path or not path.is_file():
            raise ValueError("expected regular build input without symlinks")
        mode = stat.S_IMODE(path.stat().st_mode) & 0o777
        if copy is not None:
            target = copy / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            with path.open("rb") as src, target.open("xb") as dst:
                shutil.copyfileobj(src, dst)
            target.chmod(mode)
            path = target
        with path.open("rb") as src:
            entries.append(f"{sha256(src).hex()} {mode:03o} {name}\n")
    return "".join(entries).encode()


def main():
    root = Path.cwd().resolve()
    dist = root/"dist"
    if dist.is_symlink():
        raise ValueError("unsafe dist directory")
    dist.mkdir(exist_ok=True)
    output = dist/("candidate-"+uuid.uuid4().hex)
    with tempfile.TemporaryDirectory(dir=dist, prefix=".building-") as directory:
        stage = Path(directory)
        names = sources()
        pinned = snapshot(root, names, stage)
        env = build_env()
        for args in [("oci", "ARCH="+arch) for arch in ARCHES] + [("security",)]:
            subprocess.run(["make", *args], cwd=stage, env=env, stdin=subprocess.DEVNULL, check=True, timeout=1800)
        if snapshot(stage, names) != pinned or snapshot(root, sources()) != pinned:
            raise ValueError("source changed, rebuild the candidate")
        result = stage/"dist"
        expected = payload(result/"security", dist=result)
        require_tree(result, expected)
        (result/"SOURCE").write_bytes(pinned)
        sums = []
        for path in sorted(result.rglob("*")):
            if path.is_symlink():
                raise ValueError("unexpected link in candidate")
            if path.is_file():
                with path.open("rb") as stream:
                    sums.append(f"{sha256(stream).hex()}  {path.relative_to(result)}\n")
        (result/"SHA256SUMS").write_text("".join(sums))
        require_tree(result, [*expected, result/"SOURCE", result/"SHA256SUMS"])
        result.rename(output)
    print(f"Local unsigned candidate {output} (source sha256:{hashlib.sha256(pinned).hexdigest()})")


if __name__ == "__main__":
    os.umask(0o077)
    main()
