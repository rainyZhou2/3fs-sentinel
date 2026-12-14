{{- define "3fsrf.name" -}}
{{- if regexMatch "^[0-9]" .Release.Name -}}srf-{{- end -}}
{{- printf "%s-3fsrf" .Release.Name -}}
{{- end -}}

{{- define "3fsrf.selector" -}}
app.kubernetes.io/name: 3fsrf
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end -}}

{{- define "3fsrf.validate" -}}
{{- $repo := required "image.repository is required" .Values.image.repository -}}
{{- $digest := required "image.digest is required" .Values.image.digest -}}
{{- $token := required "api.tokenSecret is required" .Values.api.tokenSecret -}}
{{- $tls := required "api.tlsSecret is required" .Values.api.tlsSecret -}}
{{- $private := list $token $tls -}}
{{- $api := .Values.api -}}
{{- if or $api.viewerTokenSecret $api.summaryTokenSecret -}}
{{- if or (not $api.readCluster) (not (or $api.enableConsole $api.enableExport)) -}}{{ fail "restricted tokens require api.readCluster and an enabled console" }}{{- end -}}
{{- else if $api.readCluster -}}{{ fail "api.readCluster requires a restricted token" }}{{- end -}}
{{- range $name := list $api.viewerTokenSecret $api.summaryTokenSecret -}}
{{- if $name -}}{{- $private = append $private $name -}}{{- end -}}
{{- end -}}
{{- if .Values.approval.enabled -}}
{{- $webhook := required "webhook.tlsSecret is required for approval" .Values.webhook.tlsSecret -}}
{{- $key := required "approval.keySecret is required for approval" .Values.approval.keySecret -}}
{{- $client := required "approval.clientCAConfigMap is required for approval" .Values.approval.clientCAConfigMap -}}
{{- $bundle := required "approval.serverCABundle is required for approval" .Values.approval.serverCABundle -}}
{{- $sources := required "approval.sourceCIDRs must identify the API server" .Values.approval.sourceCIDRs -}}
{{- if or (empty $sources) (ne (b64enc (b64dec $bundle)) $bundle) -}}
{{- fail "approval requires API server source CIDRs and a base64 CA bundle" -}}
{{- end -}}
{{- $private = concat $private (list $webhook $key) -}}
{{- end -}}
{{- if ne (len $private) (len (uniq $private)) -}}{{ fail "each controller credential must use a separate Secret" }}{{- end -}}
{{- range .Values.rbac.secretNames -}}
{{- if has . $private -}}{{ fail "provider Secret access must exclude controller credentials" }}{{- end -}}
{{- end -}}
{{- end -}}
