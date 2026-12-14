# Review a maintenance recommendation

Use a non-production namespace and a current `Simulated` plan. The API server must grant the reviewer `get` on the plan. The controller must have HTTPS and `--enable-export` (Helm `api.enableExport`) enabled. This flag grants the existing bearer token access to **both snapshots and detailed analyses** in the controller namespace. Restrict its distribution and network access. Keep the token in a protected file with mode 0600. Use a trusted controller name and CA. No 3FS write permissions are needed.

## Inspect and pin

Set `PLAN`, `NS`, `SERVER` and `TOKEN_FILE` for the test environment. Use the same kubeconfig for every step, or pass `--kubeconfig` explicitly. In Bash, run the following commands in a private directory.

```bash
umask 077
review=("$PLAN" --namespace "$NS" --server "$SERVER" --token-file "$TOKEN_FILE")
3fsrctl plan inspect "${review[@]}" > review.json
```

Read the entire report. Check the plan UID and generation, snapshot, action, policy and guardrails, observation window, baseline, candidate, evidence, failed or unknown checks, limitations and expiry. Record the top-level `analysisHash` from this reviewed report as `REVIEWED_HASH`. This is the content hash of the analysis manifest. The offline replay digest and snapshot hash serve different purposes.

```bash
3fsrctl plan diff "${review[@]}" --analysis-hash "$REVIEWED_HASH"
3fsrctl plan explain "${review[@]}" --analysis-hash "$REVIEWED_HASH"
3fsrctl plan export "${review[@]}" --analysis-hash "$REVIEWED_HASH" -o reviewed-analysis
3fsrctl plan replay --input "$MATCHING_SNAPSHOT_DIR" --analysis reviewed-analysis
```

The replay requires a separately verified snapshot with the exact referenced content hash. A successful inspection of an infeasible plan exposes the reasons for rejection. Only a feasible plan can be approved. Review reads do not submit an approval.

The controller exposes `GET /plans/{name}/analysis/export?namespace=...&uid=...&hash=...` behind the existing authorization and worker limits. A stale or missing binding fails closed. Both the controller and CLI verify artifact integrity. The CLI re-reads the plan before publishing a new directory. Keep exported data private and remove it under your evidence retention policy.

## Approval and negative tests

Only submit after a human has approved the recorded hash. In an isolated test cluster with the approval webhook, an authorized plan updater in the `3fsrf:approvers` group can run the following commands.

```bash
3fsrctl plan approve "$PLAN" --namespace "$NS" --analysis-hash "$REVIEWED_HASH"
3fsrctl plan get "$PLAN" --namespace "$NS"
```

`submitted` means Kubernetes accepted the update. Verify the eventual `Approved` phase and matching approver, timestamp, snapshot and analysis hashes. The hash binds the request to specific results. It cannot prove a human read them. No 3FS operation runs. If a dependency changes, the plan expires, or the update conflicts, stop and review the new simulation.

Verify that export disabled, missing or wrong credentials, wrong namespace, stale UID and mismatched hashes fail. Repeat with a changed policy or action ConfigMap, an expired snapshot, a corrupt artifact and a non-approver. Expect no approval. Monitor webhook latency against the chart's five-second timeout. The webhook bounds review to four seconds and shares simulation worker capacity. Measure performance with realistic snapshots and shared storage before enabling approval.

Local checks use synthetic simulations, a local file store, in-process handlers, admission requests and fake Kubernetes clients. The integration test also uses temporary HTTP loopback servers for Kubernetes discovery, plan reads and export. They do not establish live TLS, Kubernetes admission, shared storage or scale results.

```bash
go test -race ./internal/cli ./internal/controller ./internal/httpserver ./pkg/artifact ./cmd/controller
go test -tags=integration -run '^TestOnlinePlanExport$' ./internal/cli
```

## Upgrade and rollback

Pause approvals and back up CRs, CRDs and artifacts. Apply the updated storage cluster and maintenance plan CRDs before the new controller and CLI. Resume only when every replica enforces `spec.approval.reviewedAnalysisHash`. Existing immutable approvals retain their history. Unsigned or pending legacy approvals cannot become newly approved. Create and review new plans for changed simulator versions. Retention can retire expired, unpinned `recovery-v2` and `recovery-v3` analysis artifacts. Retain matching binaries and backups for historical replay.

For rollback, pause approvals again, stop new writers, and restore compatible controller, CLI, CRs and artifact backups together. Preserve the extended CRD until objects with the additional field have been archived and migrated. An older schema can prune the field and invalidate proofs. No SQL migration or extra cluster role is required.
