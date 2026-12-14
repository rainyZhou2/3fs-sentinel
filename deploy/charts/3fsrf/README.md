# Controller installation

Install the three CRDs from `config/crd/bases` separately before installing the chart. Review CRD updates before upgrading the controller. Use one Helm release per namespace. The Lease is named `3fsrf-controller-leader`.

Set `image.repository` and `image.digest` to the reviewed repository and its SHA-256 digest. Supply the following existing credentials using separate Secrets in the release namespace.

| Value | Required keys and use |
|---|---|
| `api.tokenSecret` | `token` with at least 32 random bytes encoded for bearer authentication |
| `api.tlsSecret` | `tls.crt` and `tls.key` for the HTTPS service |
| `webhook.tlsSecret` | `tls.crt` and `tls.key` for admission when enabled |
| `approval.keySecret` | `approval-key` with at least 32 independent random bytes shared by all replicas when enabled |

For release `primary` in namespace `reliability`, both serving certificates must cover `primary-3fsrf.reliability.svc`. Release names starting with a digit receive an additional `srf-` prefix on resources. HTTPS uses port 8443. Enforce the NetworkPolicy with a compatible CNI. The release namespace and optional `monitoring.namespace` can reach HTTPS, including unauthenticated `/metrics`. Keep both namespaces trusted.

Use `rbac.secretNames` and `rbac.configMapNames` to grant individual provider and action references. Both lists default to empty. The controller's own mounted credentials need no Secret read grant. Limit CRD status writes to the controller. Reserve the `3fsrf:approvers` group for authorized humans and grant plan updates separately.

The [console and v1 query API](../../../test/console/README.md) default to off. Set `api.enableConsole=true` for queries without downloads. For backward compatibility `api.enableExport=true` enables both the console and namespace-wide export for the operator token. Optional `api.summaryTokenSecret` and `api.viewerTokenSecret` each mount a separate protected `token` key of at least 32 bytes. Set `api.readCluster` to the exact cluster ID for these roles. Summary is overview-only. Viewers can query topology and simulations. Neither role can list plans or export artifacts. Approval uses Kubernetes credentials. Restart replicas after token rotation. Remove scoped token settings before a chart downgrade.

For [sharded position counters](../../../test/evidence/README.md), list each named ConfigMap in `rbac.configMapNames` before selecting the new root configuration. Apply updated StorageCluster CRDs before configuring `spec.observation.policyRef`. The reference names a validated policy in the same namespace. Wait for a fresh, ready observation with the matching policy hash before creating plans.

Approval defaults to disabled. Before enabling it, configure API server webhook client credentials signed by a dedicated CA. Set `approval.clientCAConfigMap` to the ConfigMap containing that CA under `ca.crt`, `approval.sourceCIDRs` to the actual API server source ranges and `approval.serverCABundle` to the base64-encoded PEM CA for the webhook serving certificate. Enabling approval installs a cluster-scoped fail-closed webhook limited to the release namespace. The webhook uses port 9443. During credential rotation, suspend approvals, restart all replicas with consistent material and recreate any superseded plans. Approval records advice only.

The default two replicas require separate schedulable nodes. Use a dedicated ReadWriteMany volume with working advisory locks, atomic rename and directory sync across nodes. Configure `storage.className` and `storage.size`, or provide `storage.existingClaim`. Ensure UID and GID 65532 have read and write access. Ensure the image contains the executable if setting `fdbcli`. Size resources against measured snapshot and simulation peaks.

Run `HELM=/path/to/helm sh deploy/charts/3fsrf/tests/render.sh` for offline validation. Before rollout, verify storage semantics, TLS trust, effective network isolation, named RBAC, leadership transfer and approval rejection on stale inputs in a test cluster. For rollback, restore the compatible chart revision and credential references. Helm leaves the generated PVC and independently installed CRDs in place. Reuse the retained claim by name during reinstall. Back up the volume and custom resources before any incompatible downgrade.

Run the [capacity preflight](../../../docs/capacity.md) with a representative snapshot before selecting a claim size. Set `storage.pinConfigMap` to an existing ConfigMap with a `pins.json` key to preserve additional reviewed evidence. Restrict updates to archive custodians. This optional read-only mount requires no controller API grant. To pause deletion during migration, set `retention: 0h` and verify the elected controller reports `srf_artifact_retention_enabled 0`. Older releases may lack these protections. Back up the volume and verify archives before a downgrade.
