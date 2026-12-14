"""Check directory locking and publication in both directions on a dedicated RWX volume."""
import argparse
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import stat
import sys
import time
import uuid


def digest(value):
    return hashlib.sha256(value).hexdigest()


def identity(session, role, node, boot):
    def fingerprint(value):
        return digest((session + "/" + value).encode()) if value else ""
    return {"role": role, "session": session, "node": fingerprint(node),
            "boot": fingerprint(boot), "nonce": secrets.token_hex(32)}


def check_peer(local, peer):
    if (not isinstance(peer, dict) or local.keys() != peer.keys()
            or peer["session"] != local["session"]
            or peer["role"] != ("reader" if local["role"] == "writer" else "writer")):
        raise ValueError("peer session or role mismatch")
    for key in ("node", "boot", "nonce"):
        if not local[key] and peer[key] == "":
            continue
        if (not local[key] or not isinstance(peer[key], str)
                or not re.fullmatch("[a-f0-9]{64}", peer[key]) or peer[key] == local[key]):
            raise ValueError("missing or repeated peer " + key)


def create(path, data):
    with path.open("xb") as out:
        out.write(data)
        out.flush()
        os.fsync(out.fileno())


def read(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError("unexpected handshake file type")
        data = stream.read(4097)
        if len(data) > 4096:
            raise ValueError("oversized handshake file")
        return data


def wait(path, deadline):
    while time.monotonic() < deadline:
        try:
            mode = path.lstat().st_mode
        except FileNotFoundError:
            time.sleep(0.05)
            continue
        if stat.S_ISLNK(mode):
            raise ValueError("symlink in handshake")
        return path
    raise TimeoutError("peer did not complete RWX handshake")


def publish_marker(path, data, fd):
    staging = path.with_suffix(".pending")
    create(staging, data)
    staging.rename(path)
    os.fsync(fd)


def exchange(root, lock_fd, writer, deadline):
    fd = os.open(wait(root, deadline), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        return exchange_at(root, lock_fd, fd, writer, deadline)
    finally:
        os.close(fd)


def exchange_at(root, lock_fd, parent_fd, writer, deadline):
    ready, ack, unlocked, done = (root / name for name in ("ready", "ack", "unlocked", "done"))
    published = root / "published"
    if writer:
        fcntl.flock(lock_fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        nonce = secrets.token_bytes(32)
        stage = root / "staging"
        stage.mkdir(mode=0o700)
        create(stage / "content", nonce)
        child = os.open(stage, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(child)
        finally:
            os.close(child)
        publish_marker(ready, b"", parent_fd)
        stage.rename(published)
        os.fsync(parent_fd)
        if read(wait(ack, deadline)) != nonce:
            raise ValueError("reader observed a different publication")
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        publish_marker(unlocked, b"", parent_fd)
        wait(done, deadline)
    else:
        wait(ready, deadline)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            pass
        else:
            raise RuntimeError("exclusive lock did not conflict with publisher")
        nonce = read(wait(published, deadline) / "content")
        if len(nonce) != 32:
            raise ValueError("partial publication")
        publish_marker(ack, nonce, parent_fd)
        wait(unlocked, deadline)
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        publish_marker(done, b"", parent_fd)
    return digest(nonce)


def probe(root, local, deadline):
    writer = local["role"] == "writer"
    if writer:
        root.mkdir(mode=0o700)
    else:
        wait(root, deadline)
    info = root.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise ValueError("unsafe session directory")
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        other = "reader" if writer else "writer"
        if writer:
            publish_marker(root / "writer", json.dumps(local).encode(), fd)
        else:
            if (root / "reader").exists():
                raise ValueError("reader already present")
        peer = json.loads(read(wait(root / other, deadline)))
        check_peer(local, peer)
        if not writer:
            # Claim the reader role before replacing a marker atomically.
            (root / "reader-claim").mkdir(mode=0o700)
            publish_marker(root / "reader", json.dumps(local).encode(), fd)
        publications = []
        for i, turn in enumerate(("forward", "reverse")):
            path = root / turn
            if (i == 0) == writer:
                path.mkdir(mode=0o700)
                os.fsync(fd)
            publications.append(exchange(path, fd, (i == 0) == writer, deadline))
        if publications[0] == publications[1]:
            raise ValueError("publication reused")
        receipt = {"session": local["session"], "publications": publications,
                   local["role"]: local, other: peer}
        proof = digest(json.dumps(receipt, sort_keys=True).encode()).encode()
        if writer:
            if read(wait(root / "receipt", deadline)) != proof:
                raise ValueError("receipt mismatch")
            publish_marker(root / "confirmed", proof, fd)
            wait(root / "finished", deadline)
            for turn in ("forward", "reverse"):
                path = root / turn
                for name in ("ready", "ack", "unlocked", "done", "published/content"):
                    (path / name).unlink()
                (path / "published").rmdir()
                path.rmdir()
            for name in ("writer", "reader", "receipt", "confirmed", "finished"):
                (root / name).unlink()
            (root / "reader-claim").rmdir()
            root.rmdir()
        else:
            publish_marker(root / "receipt", proof, fd)
            if read(wait(root / "confirmed", deadline)) != proof:
                raise ValueError("confirmation mismatch")
            publish_marker(root / "finished", b"", fd)
        if time.monotonic() > deadline:
            raise TimeoutError("RWX time budget exceeded")
        return receipt
    finally:
        os.close(fd)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("session")
    parser.add_argument("role", choices=("writer", "reader"))
    parser.add_argument("--timeout", type=int, default=60)
    parser.add_argument("--require-cross-node", action="store_true")
    parser.add_argument("--node-name", default="")
    args = parser.parse_args()
    if not (re.fullmatch("[a-f0-9]{16,64}", args.session) and 1 <= args.timeout <= 300
            and args.directory.is_absolute() and args.directory.is_dir() and not args.directory.is_symlink()):
        parser.error("expected absolute test directory, 16-64 hex digits, 1-300 seconds")
    if args.require_cross_node != bool(args.node_name) or args.node_name and (
            len(args.node_name) > 253 or not re.fullmatch(r"[a-z0-9]([a-z0-9.-]*[a-z0-9])?", args.node_name)):
        parser.error("cross-node mode requires --require-cross-node and --node-name")
    os.umask(0o077)
    started = time.monotonic()
    report = {"schema": "rwx/v1", "session": args.session, "role": args.role,
              "startedAt": datetime.now(timezone.utc).isoformat(), "crossNode": False, "passed": False}
    try:
        boot = ""
        if args.require_cross_node:
            boot = uuid.UUID(Path("/proc/sys/kernel/random/boot_id").read_text().strip()).hex
            if int(boot, 16) == 0:
                raise ValueError("missing kernel boot ID")
        local = identity(args.session, args.role, args.node_name, boot)
        report["receipt"] = probe(args.directory / ("probe-" + args.session), local, started + args.timeout)
        report.update(passed=True, crossNode=args.require_cross_node)
    except (OSError, RuntimeError, ValueError) as error:
        report["error"] = type(error).__name__
        print(error, file=sys.stderr)
    report["elapsedSeconds"] = time.monotonic() - started
    print(json.dumps(report, sort_keys=True))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
