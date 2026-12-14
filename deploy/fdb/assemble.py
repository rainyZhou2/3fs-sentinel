"""Assemble an optional local OCI archive from two approved image digests."""
import argparse
import os
from pathlib import Path
import re
import subprocess
import tempfile


def pinned(image):
    if len(image) > 320 or not re.fullmatch(
        r"[a-z0-9][a-z0-9.-]*(?::[0-9]{1,5})?(?:/[a-z0-9][a-z0-9._-]*)+@sha256:[0-9a-f]{64}",
        image,
    ):
        raise argparse.ArgumentTypeError("expected registry/repository@sha256:<digest>")
    return image


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--controller", required=True, type=pinned)
    parser.add_argument("--client", required=True, type=pinned)
    parser.add_argument("--arch", required=True, choices=("amd64", "arm64"))
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    output = args.output.absolute()
    if output.exists() or output.is_symlink():
        parser.error("output must be a new file")
    recipe = Path(__file__).with_name("Containerfile").read_bytes()
    with tempfile.TemporaryDirectory(dir=output.parent, prefix=".fdb-build-") as directory:
        subprocess.run(
            [
                "docker", "buildx", "build", "--network=none", "--provenance=false", "--platform=linux/" + args.arch,
                "--build-arg", "CONTROLLER_IMAGE=" + args.controller,
                "--build-arg", "CLIENT_IMAGE=" + args.client,
                "--output=type=oci,dest=image.tar", "-",
            ],
            input=recipe, cwd=directory, timeout=600, check=True,
        )
        staged = Path(directory) / "image.tar"
        if staged.is_symlink() or not staged.is_file() or not staged.stat().st_size:
            raise ValueError("missing OCI output")
        os.link(staged, output)


if __name__ == "__main__":
    os.umask(0o077)
    main()
