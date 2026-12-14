<h1 align="center">3FS Reliability Fabric</h1>

<p align="center">
  <strong>See which chains would lose replicas, where reads would move, and what could slow recovery.</strong>
</p>

<p align="center">
  <a href="go.mod"><img alt="Go 1.26" src="https://img.shields.io/badge/Go-1.26-007D9C?logo=go&amp;logoColor=white"></a>
  <a href="api/v1alpha1"><img alt="Kubernetes API v1alpha1" src="https://img.shields.io/badge/Kubernetes_API-v1alpha1-326CE5?logo=kubernetes&amp;logoColor=white"></a>
  <a href="deploy/charts/3fsrf"><img alt="Helm chart 0.1.0" src="https://img.shields.io/badge/Helm_chart-0.1.0-0F1689?logo=helm&amp;logoColor=white"></a>
  <a href="api/gateway/v1/gateway.proto"><img alt="Read-only access to 3FS" src="https://img.shields.io/badge/3FS_access-read--only-087F5B"></a>
</p>

<p align="center">
  <strong>English</strong> · <a href="docs/README.zh-CN.md">简体中文</a>
  <br>
  <a href="#quick-start">Quick start</a> · <a href="#maintenance-walkthrough">Maintenance walkthrough</a> · <a href="#deployment">Deployment</a> · <a href="#verification">Verification</a>
</p>

**3FS Reliability Fabric** helps storage teams evaluate maintenance on [DeepSeek 3FS](https://github.com/deepseek-ai/3FS). Capture a snapshot, simulate losing a node or device, and share the analysis so another engineer can replay the same decision offline.

The project is independent of DeepSeek. **All access to 3FS is read-only.** Approval records a recommendation in Kubernetes. It cannot upload a chain table, change target state, or restart a 3FS service.

![Simulating the loss of node 0 affects 2,344 of 100,000 chains. Of these, 1,563 lose a head or tail and 781 lose a middle replica.](docs/media/node-failure.png)

In this [synthetic cluster](test/scale/synthetic.go), every affected chain still has two serving replicas. The topology check blocks the plan because 1,563 chains lose their head or tail.

## Quick start

Run from the repository root with Go 1.26.12 and Make. This synthetic check requires no cluster, credentials, or GPUs.

```sh
make build
bin/3fsrctl --help
go run ./test/scale -iterations 1
```

The check builds a snapshot, writes and verifies it, then simulates the loss of node `0`. Look for these fields in the JSON output.

| Field | Expected value | Meaning |
|---|---:|---|
| `Nodes` | 128 | Storage nodes in the fixture |
| `Targets` | 12,288 | Targets on 2,048 SSDs |
| `Chains` | 100,000 | Three-replica chains |
| `AffectedChains` | 2,344 | Chains with a target on node `0` |

An affected chain may still serve reads. Check its surviving replicas and head or tail roles before interpreting the impact. The check removes its temporary files. See the [benchmark methodology and results](test/scale/README.md) for the workload and measurement limits.

## Maintenance walkthrough

### 1. Capture a baseline

Use a configured [Admin Gateway](cmd/admin-gateway). Set `CLUSTER_ID`, `GATEWAY` (`host:port`), and the paths to the trusted CA, client certificate, and owner-only private key. Each capture and analysis needs a new output directory.

```sh
RUN="$(mktemp -d)"
SNAPSHOT="$RUN/snapshot"
bin/3fsrctl snapshot capture --cluster "$CLUSTER_ID" --gateway "$GATEWAY" \
  --ca "$CA_FILE" --cert "$CERT_FILE" --key "$KEY_FILE" -o "$SNAPSHOT"
bin/3fsrctl snapshot verify --input "$SNAPSHOT"
```

Already have a snapshot? Set `SNAPSHOT` to its directory and `RUN` to a fresh working directory. Verify the snapshot and compare its content hash with a trusted record. A successful integrity check alone does not establish freshness or origin.

### 2. Investigate the impact

Choose a storage node ID from the snapshot. Start with chain health, then inspect the affected targets, chain tables, and projected read load.

```sh
bin/3fsrctl chain risk --input "$SNAPSHOT"
bin/3fsrctl blast-radius Node "$NODE_ID" --input "$SNAPSHOT"
bin/3fsrctl redirection Node "$NODE_ID" --input "$SNAPSHOT"
```

The same impact and redirection commands accept `SSD`, `Rack`, and `NetworkDomain`. The default policy evaluates both uniform redistribution and redistribution proportional to surviving read traffic. The simulator and optimizer honor the models selected in `spec.traffic.redistributionModels`. Missing measurements can leave utilization unknown.

### 3. Simulate and replay

Save the following as `$RUN/plan.yaml`, replacing `"0"` with the chosen node ID.

```yaml
action:
  type: FailNode
  resourceId: "0"
```

```sh
bin/3fsrctl plan simulate --input "$SNAPSHOT" -f "$RUN/plan.yaml" -o "$RUN/analysis"
bin/3fsrctl plan replay --input "$SNAPSHOT" --analysis "$RUN/analysis"
```

**Read the result before acting.** A simulation can return exit code `10` and still write a replayable analysis. Inspect `checks` and `limitations` for the reason. A replay result of `"identical"` confirms that the saved analysis was reproduced. It says nothing about whether the plan is safe today.

![3fsrctl reports 96 offline targets, blocks the plan with HeadOrTailRoleRisk and exit code 10, then reproduces the same result on replay.](docs/media/maintenance-replay.gif)

*Condensed CLI output for the synthetic node `0` failure. [View the static version](docs/media/maintenance-replay.png).*

Use `--policy` to supply a `StorageReliabilityPolicy`. For a combined scenario, replace `-f` with `--actions actions.json` containing 1–256 ordered [actions](internal/model/simulation.go). Offline simulation uses the capture time. Online approval rechecks the latest baseline, policy, versions, and expiry.

<details>
<summary><strong>More CLI examples and exit codes</strong></summary>

```sh
bin/3fsrctl recovery estimate target "$TARGET_ID" --input "$SNAPSHOT"
bin/3fsrctl timeline --input "$OLDER_SNAPSHOT" --input "$SNAPSHOT"
bin/3fsrctl optimize-table "$TABLE_ID" --version "$TABLE_VERSION" \
  --input "$SNAPSHOT" --max-evaluations 100
```

- **Recovery** estimates time and bandwidth for observed tasks using source, destination, and network budgets.
- **Timeline** compares snapshots of one cluster in increasing observation order. Workload correlations alone cannot establish causality.
- **Placement** evaluates swaps and replacements. It reports candidates pruned by score bounds separately from full simulations. Only a fully simulated, feasible improvement can be selected.

| Code | Meaning |
|---:|---|
| 0 | Command succeeded |
| 2 | Invalid command or input |
| 3 | Artifact or hash error |
| 4 | Analysis or plan prerequisites unmet |
| 5 | Remote operation failed |
| 10 | Risk detected, insufficient evidence, or a failed guardrail |

</details>

### 4. Stage maintenance and verify recovery

Use a full observation with physical placement, aligned position metrics, independent path health and measured capacity. A topology-only capture will generally block recommendations.

```sh
bin/3fsrctl plan schedule --input "$SNAPSHOT" --policy "$POLICY" --node "$NODE_ID" --node "$NEXT_ID" --max-batch 2
bin/3fsrctl plan verify-rejoin --input "$SNAPSHOT" --after "$AFTER" --policy "$POLICY" --node "$NODE_ID"
```

[Batch planning](test/maintenance/README.md) checks the starting state, shared chains, ordered roles and projected outage. Add `--secondary-node` for an extra concurrent failure. Every batch requires a fresh observation and a new review. Use [plan batch and review-rejoin](test/maintenance/batches.md) to bind the approved node set and stress scenario to a signed plan. Compare [risk trends and job exposure](test/history/README.md) under a single explicit policy. [Drill calibration](test/lab/README.md) records a forecast with `lab prepare` and scores independent observations with `lab calibrate`.

## Web console

Open `/console/` on the Controller HTTPS endpoint to explore nodes, targets, chains, risks and recovery tasks, simulate maintenance or look up a plan. Set `api.enableConsole=true` to enable the [console and v1 queries](test/console/README.md) with downloads disabled. Optional summary and viewer tokens are scoped to one cluster. **Enabling `api.enableExport` grants the operator token access to snapshot and analysis downloads across the namespace.** The console performs no changes to 3FS.

Use the [capacity preflight](docs/capacity.md) to size retention and the [offline upgrade matrix](test/upgrade/README.md) to check compatibility. Operators can compare role changes and split batches in the console, then download a fresh, unapproved plan. Submission and approval require separate Kubernetes permissions.

![Chinese console showing risk and recovery on a synthetic cluster](test/console/overview.png)

## Deployment

| Component | Responsibility |
|---|---|
| [`3fsrf-admin-gateway`](deploy/systemd/3fsrf-admin-gateway.service) | Runs on a management host. Only allowlisted read queries reach `admin_cli`. Clients authenticate with mTLS. |
| [`3fsrf-collector`](deploy/collector/README.md) | Reads Linux NVMe and RDMA counters, verifies device mappings through the Gateway and publishes mTLS telemetry. |
| [`3fsrfd`](cmd/controller) | Uses a Kubernetes Lease to elect one writer per namespace. Ready replicas can serve published snapshots from shared storage. |
| [`3fsrctl`](internal/cli) | Captures or exports snapshots, runs offline analysis, and submits approval requests through Kubernetes. |

Install the [three CRDs](config/crd) separately. Follow the [Helm installation guide](deploy/charts/3fsrf/README.md) for image digests, named Secret access, TLS, and storage. The default two replicas require separate nodes and a shared ReadWriteMany volume with cross-node locking and atomic rename. **Export and approval are disabled by default.**

Topology alone cannot confirm physical placement, capacity, or end-to-end health. Optional [providers](internal/provider) ingest ClickHouse counters, FoundationDB status, device telemetry, and workload mappings. Use [sharded mapping files](test/evidence/README.md) for full position counters. Recovery byte counts, capacity, end-to-end probes and training metrics require independently measured inputs. Pin the observation policy with `StorageCluster.spec.observation.policyRef` to use the same validated revision for capture and plans. The standard image omits `fdbcli`. See [optional client packaging](deploy/fdb/README.md) and [RBAC verification](test/lab/permissions.md). Chunk-level verification remains disabled (`chunkLevelVerified=false`).

[Operations guide (中文)](docs/operations.md) · [Prometheus alerts](deploy/monitoring/alerts.yaml) · [Grafana dashboard](deploy/monitoring/dashboard.json)

Use [doctor and lab comparisons](test/lab/README.md) to check recommendation prerequisites and compare predictions with measurements. [Review the analysis](test/review/README.md) before submitting its exact hash for approval. Export grants access to both snapshots and analyses. Check the [upgrade sequence](docs/operations.md) before changing CRDs or the simulator.

## Verification

| Command | Scope |
|---|---|
| `make verify` | Go checks, tests, race detector, builds, module checks, and Helm rendering. Includes local RWX and signing checks. Requires Helm, Python 3 and OpenSSL. |
| `make integration KUBEBUILDER_ASSETS="$KUBEBUILDER_ASSETS"` | Isolated API server and etcd, mTLS, leader failover, and CLI replay. Requires envtest binaries and loopback access. |
| `make scale` | At least 20 synthetic snapshot and failure simulation runs. |
| `make scale-full` | Full synthetic counter capture across 300,000 positions, followed by maintenance simulation and replay. |
| `make linux ARCH=amd64` | Static Linux binaries. Also supports `arm64`. |
| `make oci ARCH=arm64` | Local Controller image archive and content verification. Requires Docker Buildx and Python 3. |

[Compatibility matrix](test/compatibility/README.md) · [Telemetry](test/evidence/README.md) · [Shared storage](test/ha/README.md) · [Soak](test/scale/README.md) · [Security and signing](test/packaging/README.md)

Local tests use synthetic 3FS output and a shared directory on one host. Production rollout still requires live data calibration, cross-node storage and failover tests, admission and permission checks, soak testing, and security review.

## Contributing

Useful contributions include sanitized management output with the exact 3FS revision, regression cases with expected chain states, and measured recovery traces. Remove credentials, private hostnames, and workload identifiers before sharing.

**Topics** · `3fs` `distributed-storage` `storage-reliability` `failure-simulation` `ai-infrastructure` `kubernetes` `sre` `golang`

### Local and field acceptance

Run [isolated tests](test/lab/README.md) with `make integration`, `make clickhouse-integration` and `make scale-full`. Build unsigned Linux archives, OCI images and scan reports with [make candidate](test/packaging/README.md). The [collector](deploy/collector/README.md) accepts measured recovery counters over mTLS and checks a dedicated read-only probe. Use `lab verify` to check evidence coverage and `lab permissions` to audit the controller account. A v3 forecast adds an independent signed receipt and explicit point-error tolerances. Historical backtests cannot pass acceptance. Verify [cross-node storage and continuous failover monitoring](test/ha/README.md) separately on approved infrastructure.
