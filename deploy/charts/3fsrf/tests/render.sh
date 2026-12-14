#!/bin/sh
set -eu
helm=${HELM:-helm}
chart=$(cd "$(dirname "$0")/.." && pwd)
digest=sha256:$(printf '%064d' 1)
render() {
  "$helm" template primary "$chart" --kube-version 1.36.0 --namespace reliability \
    --set image.repository=registry.invalid/3fsrfd --set-string "image.digest=$digest" \
    --set api.tlsSecret=api-cert --set api.tokenSecret=api-token "$@"
}
reject() {
  if render "$@" >/dev/null 2>&1; then
    echo "accepted invalid chart options: $*" >&2
    exit 1
  fi
}
"$helm" lint --strict "$chart" --set image.repository=registry.invalid/3fsrfd --set-string "image.digest=$digest" --set api.tlsSecret=api-cert --set api.tokenSecret=api-token
base=$(render)
for marker in 'kind: Deployment' 'replicas: 2' 'kind: PodDisruptionBudget' 'ReadWriteMany' 'kind: Role' 'kind: NetworkPolicy' 'requiredDuringSchedulingIgnoredDuringExecution' 'readOnlyRootFilesystem: true' '--namespace=reliability'; do
  printf '%s\n' "$base" | grep -Fq -- "$marker"
done
if printf '%s\n' "$base" | grep -Eq 'kind: (ClusterRole|MutatingWebhookConfiguration)|--approval-key-file|resources:.*(secrets|configmaps)'; then exit 1; fi
enabled=$(render --set storage.existingClaim=shared --set approval.enabled=true --set approval.keySecret=signing --set webhook.tlsSecret=webhook-cert --set approval.serverCABundle=Y2E= --set approval.clientCAConfigMap=apiserver-ca --set 'approval.sourceCIDRs[0]=192.0.2.1/32' --set 'rbac.configMapNames[0]=topology' --set 'rbac.secretNames[0]=gateway' --set monitoring.namespace=observability)
for marker in 'kind: MutatingWebhookConfiguration' 'failurePolicy: Fail' '--approval-key-file=' '--webhook-client-ca=ca.crt' 'kubernetes.io/metadata.name: "reliability"' 'resourceNames:' 'observability'; do
  printf '%s\n' "$enabled" | grep -Fq -- "$marker"
done
if printf '%s\n' "$enabled" | grep -q 'kind: PersistentVolumeClaim'; then exit 1; fi
reject --set replicas=1
reject --set approval.enabled=true
reject --set-string image.digest=latest
reject --set 'rbac.secretNames[0]=*'
reject --set api.tokenSecret=
reject --set 'rbac.secretNames[0]=api-token'
lab=$(render -f "$chart/../../../test/lab/values.yaml")
for marker in '--enable-export' '/usr/bin/fdbcli' 'lab-evidence' 'lab-telemetry' 'counters-config'; do
  printf '%s\n' "$lab" | grep -Fq -- "$marker"
done
if printf '%s\n' "$lab" | grep -Eq 'kind: MutatingWebhookConfiguration|--approval-key-file'; then exit 1; fi
scoped=$(render --set api.enableConsole=true --set api.readCluster=east --set api.viewerTokenSecret=details --set api.summaryTokenSecret=overview)
for marker in '--enable-console=true' '--enable-export=false' '--read-cluster=east' '--viewer-token-file=/credentials/api/viewer' '--summary-token-file=/credentials/api/summary' 'path: summary' 'path: viewer'; do
  printf '%s\n' "$scoped" | grep -Fq -- "$marker"
done
reject --set api.enableConsole=true --set api.viewerTokenSecret=details
reject --set api.readCluster=east --set api.summaryTokenSecret=overview
reject --set api.enableConsole=true --set api.readCluster=east --set api.viewerTokenSecret=api-token
reject --set api.enableConsole=true --set api.readCluster=east --set api.summaryTokenSecret=details --set 'rbac.secretNames[0]=details'
if printf '%s\n' "$base" | grep -q 'retention-pins'; then exit 1; fi
pinned=$(render --set storage.pinConfigMap=review-pins --set retention=0h)
for marker in '--retention=0h' '--retention-pins-file=/etc/3fsrf-retention/pins.json' 'name: "review-pins"' 'key: pins.json, path: pins.json' 'mountPath: /etc/3fsrf-retention, readOnly: true'; do
  printf '%s\n' "$pinned" | grep -Fq -- "$marker"
done
reject --set storage.pinConfigMap=../invalid
reject --set storage.pinConfigMap=bad..name
reject --set retention=-1h
