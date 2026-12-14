"""Check that paired RWX receipts describe the same successful cross-node exchange."""
import argparse
import json
from pathlib import Path
import re
import sys

if __package__:
    from .rwx import check_peer, read
else:
    from rwx import check_peer, read


def verify(session, writer, reader):
    if not re.fullmatch("[a-f0-9]{16,64}", session):
        raise ValueError("invalid session ID")
    for report, role in ((writer, "writer"), (reader, "reader")):
        if (not isinstance(report, dict) or report.get("schema") != "rwx/v1" or report.get("role") != role
                or report.get("passed") is not True or report.get("crossNode") is not True
                or report.get("session") != session or "error" in report):
            raise ValueError("missing successful cross-node report for " + role)
    receipt = writer.get("receipt")
    if not isinstance(receipt, dict) or receipt != reader.get("receipt") or receipt.get("session") != session:
        raise ValueError("receipts disagree")
    for role in ("writer", "reader"):
        peer = receipt.get(role)
        if (not isinstance(peer, dict) or set(peer) != {"role", "session", "node", "boot", "nonce"}
                or peer["session"] != session or peer["role"] != role
                or not all(isinstance(peer[k], str) and re.fullmatch("[a-f0-9]{64}", peer[k])
                           for k in ("node", "boot", "nonce"))):
            raise ValueError("invalid host evidence")
    check_peer(receipt["writer"], receipt["reader"])
    values = receipt.get("publications")
    if (not isinstance(values, list) or len(values) != 2 or values[0] == values[1]
            or not all(isinstance(v, str) and re.fullmatch("[a-f0-9]{64}", v) for v in values)):
        raise ValueError("expected two distinct publications")
    return session


def unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate JSON key")
    return obj


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("session")
    parser.add_argument("writer", type=Path)
    parser.add_argument("reader", type=Path)
    args = parser.parse_args()
    try:
        verify(args.session, json.loads(read(args.writer), object_pairs_hook=unique),
               json.loads(read(args.reader), object_pairs_hook=unique))
    except (OSError, ValueError) as error:
        print(error, file=sys.stderr)
        sys.exit(1)
    print(json.dumps({"schema": "rwx-pair/v1", "session": args.session, "matched": True}))
