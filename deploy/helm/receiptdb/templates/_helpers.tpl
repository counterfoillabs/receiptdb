{{- define "receiptdb.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}{{ .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else -}}{{ printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" }}{{- end -}}
{{- end -}}

{{- define "receiptdb.selectorLabels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/* The API pods only: the Service, PDB and anti-affinity must not match housekeeping job pods. */}}
{{- define "receiptdb.apiSelectorLabels" -}}
{{ include "receiptdb.selectorLabels" . }}
app.kubernetes.io/component: api
{{- end -}}

{{- define "receiptdb.labels" -}}
{{ include "receiptdb.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end -}}

{{/* The pod settings shared by the API and the housekeeping jobs: the service account, whether its token is mounted
     (GB-19: Community never calls the Kubernetes API; Vault's Kubernetes auth and its Agent need it), the writable
     directories a read-only root leaves (receiptdb.writableMounts) and the extra volumes. */}}
{{- define "receiptdb.podBase" -}}
automountServiceAccountToken: {{ .Values.serviceAccount.automountToken }}
{{- if or .Values.serviceAccount.create .Values.serviceAccount.name }}
serviceAccountName: {{ include "receiptdb.serviceAccountName" . }}
{{- end }}
volumes:
  - {name: receiptdb-tmp, emptyDir: {}}
  - {name: receiptdb-cache, emptyDir: {}}
{{- with .Values.extraVolumes }}
{{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{/* The directories a ReceiptDB container writes with its root read-only: /tmp (temporary files, a server's CPU
     pinning slots) and the user's cache (a model an embedder downloads, in an image built with one), each
     unless extraVolumeMounts mounts a volume of the user's at that path. */}}
{{- define "receiptdb.writableMounts" -}}
{{- $taken := list -}}
{{- range .Values.extraVolumeMounts }}{{ $taken = append $taken (trimSuffix "/" (toString .mountPath)) }}{{ end -}}
{{- /* A path extraVolumeMounts mounts is the user's: the chart's emptyDir there would collide at apply. */ -}}
{{- if not (has "/tmp" $taken) }}
- {name: receiptdb-tmp, mountPath: /tmp}
{{- end }}
{{- if not (has "/home/receipt/.cache" $taken) }}
- {name: receiptdb-cache, mountPath: /home/receipt/.cache}
{{- end }}
{{- end -}}

{{/* The watcher Deployments' pod annotations (the connector watchers and the authorization watcher):
     watcherPodAnnotations when set, even to {}, else jobPodAnnotations, which they took before it existed. */}}
{{- define "receiptdb.watcherPodAnnotations" -}}
{{- $annotations := .Values.jobPodAnnotations -}}
{{- if not (kindIs "invalid" .Values.watcherPodAnnotations) }}{{ $annotations = .Values.watcherPodAnnotations }}{{ end -}}
{{- with $annotations }}{{ toYaml . }}{{ end -}}
{{- end -}}

{{- define "receiptdb.serviceAccountName" -}}
{{ .Values.serviceAccount.name | default (include "receiptdb.fullname" .) }}
{{- end -}}

{{/* repository@digest when image.digest is set (the digest a `cosign verify` printed), else repository:tag. */}}
{{- define "receiptdb.image" -}}
{{- if contains "@" .Values.image.repository -}}
{{- fail "image.repository holds a digest: put the repository in image.repository and the digest (sha256:...) in image.digest" -}}
{{- end -}}
{{- with .Values.image.digest -}}
{{- if not (hasPrefix "sha256:" .) }}{{ fail "image.digest must start with sha256:" }}{{ end -}}
{{ $.Values.image.repository }}@{{ . }}
{{- else -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end -}}
{{- end -}}

{{/* The container settings shared by the API and the housekeeping jobs: (dict "root" $ "job" true|false
     "sources" true|false). The Jobs' env is `env` with `jobEnv` over it; "sources" adds `connectorSecret`, the
     connectors' source tokens (the API pod holds them only while a connector is rechecked). */}}
{{- define "receiptdb.containerBase" -}}
{{- $root := .root -}}
{{- $env := $root.Values.env -}}
{{- if .job }}{{ $env = merge (deepCopy ($root.Values.jobEnv | default dict)) $root.Values.env }}{{ end -}}
{{- $sources := and .sources $root.Values.connectorSecret -}}
{{- $subjectSecret := and $root.Values.requireSubjectSecret (not (hasKey $env "RECEIPTDB_SUBJECT_SECRET_FILE")) (not (hasKey $env "RECEIPTDB_SUBJECT_SECRET")) -}}
{{- if and $subjectSecret (not $root.Values.existingSecret) }}
{{- fail "RECEIPTDB_SUBJECT_SECRET has no source: set existingSecret to a Secret holding it, set RECEIPTDB_SUBJECT_SECRET_FILE in env, or set requireSubjectSecret: false (docs/ops/deploy.md, \"The subject secret\")" }}
{{- end -}}
image: {{ include "receiptdb.image" $root }}
imagePullPolicy: {{ $root.Values.image.pullPolicy }}
{{- if or $root.Values.existingSecret $sources }}
envFrom:
{{- with $root.Values.existingSecret }}
  - secretRef:
      name: {{ . }}
{{- end }}
{{- if $sources }}
  - secretRef:
      name: {{ $root.Values.connectorSecret }}
{{- end }}
{{- end }}
env:
{{- range $k, $v := $env }}
  - name: {{ $k }}
    value: {{ $v | quote }}
{{- end }}
{{- if $subjectSecret }}
  - name: RECEIPTDB_SUBJECT_SECRET  # required (requireSubjectSecret): without the key the pod doesn't start
    valueFrom:
      secretKeyRef:
        name: {{ $root.Values.existingSecret }}
        key: RECEIPTDB_SUBJECT_SECRET
{{- end }}
{{- if and $root.Values.pii.analyzer.enabled (not (hasKey $env "RECEIPTDB_PII_URL")) }}
  - name: RECEIPTDB_PII_URL  # the chart's analyzer (pii.yaml)
    value: {{ printf "http://%s-presidio:3000" (include "receiptdb.fullname" $root) | quote }}
{{- end }}
volumeMounts:
{{- include "receiptdb.writableMounts" $root | trim | nindent 2 }}
{{- with $root.Values.extraVolumeMounts }}
{{- toYaml . | nindent 2 }}
{{- end }}
securityContext:
  readOnlyRootFilesystem: {{ $root.Values.readOnlyRootFilesystem }}
  runAsNonRoot: true
  runAsUser: 10001  # the image's `receipt` user
  allowPrivilegeEscalation: false
  capabilities: {drop: [ALL]}
  seccompProfile: {type: RuntimeDefault}  # with the lines above, the `restricted` Pod Security Standard
{{- end -}}
