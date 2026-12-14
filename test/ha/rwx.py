"""Exercise cross-client flock, publication and re-acquisition on a dedicated test volume."""
import argparse
import fcntl
import os
from pathlib import Path
import re
import secrets
import time


def create(path, data):
    with path.open("xb") as out:
        out.write(data)
        out.flush()
        os.fsync(out.fileno())


def probe(root, role, deadline):
    def wait(predicate):
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(0.05)
        raise TimeoutError("peer did not complete RWX handshake")

    ready, ack, unlocked, done = (root / name for name in ("ready", "ack", "unlocked", "done"))
    published = root / "published"
    if role == "writer":
        root.mkdir(mode=0o700)
    else:
        wait(ready.is_file)
    if root.is_symlink() or not root.is_dir():
        raise ValueError("invalid session directory")
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        if role == "writer":
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            nonce = secrets.token_bytes(32)
            stage = root / "staging"
            stage.mkdir(mode=0o700)
            create(stage / "content", nonce)
            child = os.open(stage, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(child)
            finally:
                os.close(child)
            create(ready, b"")
            stage.rename(published)
            os.fsync(fd)
            wait(ack.is_file)
            if ack.read_bytes() != nonce:
                raise ValueError("reader observed a different publication")
            fcntl.flock(fd, fcntl.LOCK_UN)
            create(unlocked, b"")
            wait(done.is_file)
            for file in (ack, ready, unlocked, done, published / "content"):
                file.unlink()
            published.rmdir()
            root.rmdir()
        else:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                pass
            else:
                raise RuntimeError("exclusive lock did not conflict with publisher")
            wait(published.is_dir)
            with (published / "content").open("rb") as stream:
                nonce = stream.read(33)
            if len(nonce) != 32:
                raise ValueError("partial publication")
            create(root / "reader", nonce)
            (root / "reader").rename(ack)
            os.fsync(fd)
            wait(unlocked.is_file)
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(fd, fcntl.LOCK_UN)
            create(done, b"")
    finally:
        os.close(fd)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("session")
    parser.add_argument("role", choices=("writer", "reader"))
    parser.add_argument("--timeout", type=int, default=60)
    args = parser.parse_args()
    if not (re.fullmatch("[a-f0-9]{16,64}", args.session) and 1 <= args.timeout <= 300
            and args.directory.is_absolute() and args.directory.is_dir()):
        parser.error("expected absolute test directory, 16-64 hex digits, 1-300 seconds")
    os.umask(0o077)
    probe(args.directory / ("probe-" + args.session), args.role, time.monotonic() + args.timeout)
    print(args.role, "handshake complete")
