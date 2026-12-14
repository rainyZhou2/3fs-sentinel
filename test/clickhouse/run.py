"""Run the provider against a disposable, network-isolated ClickHouse instance."""
import argparse
import hashlib
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import tempfile
import time

HERE = Path(__file__).resolve().parent
IMAGE = "clickhouse/clickhouse-server@sha256:86e6acceeacb49202fd694b77b4f7fcd6e022b52a29b0568fbfb4b05e8f6b2e7"
VERSION = "25.8.16.34"


def run(*args, timeout=30, data=None, env=None):
    return subprocess.run(args, input=data, text=True, stdout=subprocess.PIPE, check=True,
                          env=env, timeout=timeout).stdout.strip()


def local_docker():
    endpoint = os.environ.get("DOCKER_HOST") or run(
        "docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
    if not endpoint.startswith("unix:///"):
        raise RuntimeError("local Docker Unix socket required")
    return ("docker", "--host", endpoint)


def exercise(docker, cid, binary, full, layout):
    execute = (*docker, "exec", "-i", cid)
    client = (*execute, "clickhouse-client", "--host", "127.0.0.1", "--multiquery")
    deadline = time.monotonic() + 40
    while True:
        probe = subprocess.run(client, input="SELECT version()", text=True,
                               capture_output=True, timeout=5)
        if probe.returncode == 0:
            if probe.stdout.strip() != VERSION:
                raise RuntimeError("unexpected ClickHouse version")
            break
        if time.monotonic() >= deadline or run(*docker, "inspect", "-f", "{{.State.Running}}", cid) != "true":
            print(run(*docker, "logs", "--tail", "20", cid))
            raise RuntimeError("ClickHouse did not become ready")
        time.sleep(0.25)
    token = secrets.token_hex(32)
    password_hash = hashlib.sha256(token.encode()).hexdigest()
    fixture = "scale.sql" if full else "fixture.sql"
    schema = "upstream.sql" if layout == "upstream" else "schema.sql"
    run(*client, timeout=90, data=(HERE/schema).read_text() + (HERE/fixture).read_text() + f"""
        CREATE USER rfreader IDENTIFIED WITH sha256_hash BY '{password_hash}' HOST LOCAL;
        CREATE USER rfdenied IDENTIFIED WITH sha256_hash BY '{password_hash}' HOST LOCAL;
        GRANT SELECT ON `3fs`.counters TO rfreader;
        """)
    run(*docker, "cp", str(binary), cid + ":/tmp/provider.test")
    test = (*docker, "exec", "--env", "RF_COUNTERS_TEST_TOKEN", "--env", "RF_COUNTERS_LAYOUT", cid, "/tmp/provider.test",
            "-test.v", "-test.timeout=120s")
    env = dict(os.environ, RF_COUNTERS_TEST_TOKEN=token, RF_COUNTERS_LAYOUT=layout)
    row_budget = 24_000_000 if full else 5_500_000
    if layout == "upstream":
        estimate = run(*docker, "exec", "-i", "--env", "CLICKHOUSE_PASSWORD", cid,
                       "clickhouse-client", "--host", "127.0.0.1", "--user", "rfreader",
                       "--param_read_metric=reads", "--param_write_metric=writes",
                       "--param_start=1767223860" if full else "--param_start=1767225600",
                       "--param_end=1767225660", data=(HERE.parent/"evidence"/"preflight.sql").read_text(),
                       env=dict(os.environ, CLICKHOUSE_PASSWORD=token))
        database, table, parts, estimated, marks = estimate.split("\t")
        tags = 300_000 if full else 20_481
        if (database, table) != ("3fs", "counters") or not 0 < int(estimated) <= row_budget - tags or min(int(parts), int(marks)) < 1:
            raise RuntimeError("unexpected native preflight: " + estimate)
        print("Upstream preflight (database, table, parts, rows, marks):", estimate, flush=True)
    case = "TestLiveFullScale" if full else "TestLiveShards"
    subprocess.run([*test, f"-test.run=^{case}$"], check=True, timeout=130, env=env)
    counts = run(*client, data="""
        SYSTEM FLUSH LOGS;
        SELECT count(), sum(result_rows), sum(read_rows), max(read_rows), sum(read_bytes)
        FROM system.query_log
        WHERE user='rfreader' AND type='QueryFinish' AND query_kind='Select'
          AND position(query,'FROM 3fs.counters') > 0;
        """)
    queries, rows, scanned, peak, size = map(int, counts.split("\t"))
    expected = (1 if layout == "upstream" else (147 if full else 11), 18_600_000 if full else 286_734)
    if (queries, rows) != expected:
        raise RuntimeError("unexpected server query and row counts: " + counts)
    if not rows <= scanned <= row_budget or peak > row_budget // queries or not 0 < size <= 16 << 30:
        raise RuntimeError("unexpected server read volume: " + counts)
    print("ClickHouse", VERSION, layout, "queries, result rows, read rows, max read rows, read bytes:", counts, flush=True)
    if full:
        return
    cases = "Gaps|Refusal" if layout == "upstream" else "Legacy|Gaps|Refusal"
    subprocess.run([*test, f"-test.run=^TestLive({cases})$"], check=True, timeout=100, env=env)


def terminate(_sig, _frame):
    raise SystemExit("interrupted ClickHouse integration")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--full", action="store_true", help="measure 300,000 positions and 18.6 million rows")
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, terminate)
    docker = local_docker()
    arch = run(*docker, "image", "inspect", "--format", "{{.Architecture}}", IMAGE)
    if arch not in {"arm64", "amd64"}:
        raise RuntimeError("unsupported container CPU")
    with tempfile.TemporaryDirectory(prefix="3fsrf-clickhouse-") as scratch:
        binary = Path(scratch)/"provider.test"
        run("go", "test", "-mod=readonly", "-c", "-tags=clickhouseintegration", "-o", str(binary), "./test/clickhouse",
            timeout=180, env=dict(os.environ, GOOS="linux", GOARCH=arch, CGO_ENABLED="0"))
        for layout in ("batched", "upstream"):
            isolated(docker, binary, args.full, layout)


def isolated(docker, binary, full, layout):
    cidfile = binary.parent / layout
    try:
        run(*docker, "create", "--pull=never", "--cidfile", str(cidfile),
            "--network=none", "--user=101:101", "--cap-drop=ALL",
            "--security-opt=no-new-privileges", "--cpus=2", "--memory=2g",
            "--pids-limit=1024", "--tmpfs", "/var/lib/clickhouse:uid=101,gid=101,size=512m",
            "--tmpfs", "/var/log/clickhouse-server:uid=101,gid=101,size=64m",
            "--entrypoint=/usr/bin/clickhouse", IMAGE, "server",
            "--config-file=/etc/clickhouse-server/config.xml",
            "--", "--background_schedule_pool_size=16")
        cid = cidfile.read_text().strip()
        if not re.fullmatch("[0-9a-f]{64}", cid):
            raise RuntimeError("invalid disposable container ID")
        if run(*docker, "inspect", "-f", "{{.HostConfig.NetworkMode}}", cid) != "none":
            raise RuntimeError("container must be network isolated")
        run(*docker, "start", cid)
        exercise(docker, cid, binary, full, layout)
    finally:
        if cidfile.is_file():
            cid = cidfile.read_text().strip()
            if re.fullmatch("[0-9a-f]{64}", cid):
                if run(*docker, "rm", "--force", "--volumes", cid) != cid:
                    raise RuntimeError("could not confirm disposable container removal")
                print("Removed disposable ClickHouse container and its volumes")


if __name__ == "__main__":
    main()
