{{- define "spooltail.env" -}}
{{- $ha := .Values.ha | default (dict "enabled" false) -}}
- name: SPOOLTAIL_DRAIN_SECS
  value: {{ .Values.drainSeconds | default 20 | quote }}
- name: SPOOLTAIL_DISK_RESERVE_BYTES
  value: {{ .Values.diskReserveBytes | default "0" | quote }}
- name: SPOOLTAIL_DISK_LIMIT_BYTES
  value: {{ .Values.diskLimitBytes | default "0" | quote }}
{{- if .Values.packSealed }}
- name: SPOOLTAIL_PACK_SEALED
  value: "1"
- name: SPOOLTAIL_PACK_MIN_AGE_SECS
  value: {{ .Values.packMinAgeSeconds | quote }}
{{- end }}
{{- with .Values.retention }}
- name: SPOOLTAIL_RETENTION
  value: {{ . | toJson | quote }}
{{- end }}
{{- with .Values.retireAuditTopics }}
- name: SPOOLTAIL_RETIRE_AUDIT_TOPICS
  value: {{ . | toJson | quote }}
{{- end }}
{{- if .Values.wakeDeferred }}
- name: SPOOLTAIL_WAKE_DEFERRED
  value: "1"
{{- end }}
{{- if .Values.requestLog }}
- name: SPOOLTAIL_REQUEST_LOG
  value: "1"
{{- end }}
{{- with .Values.tracesEndpoint }}
- name: OTEL_EXPORTER_OTLP_TRACES_ENDPOINT
  value: {{ . | quote }}
{{- end }}
{{- if $ha.enabled }}
- name: SPOOLTAIL_REPLICA_INTERVAL_SECS
  value: {{ $ha.replicaIntervalSeconds | quote }}
- name: SPOOLTAIL_REPLICA_KEEP
  value: {{ $ha.replicaKeep | quote }}
{{- end }}
- name: SPOOLTAIL_DATA
  value: {{ ternary "/data/broker" "/data" (or .Values.replication.enabled (and $ha.enabled (eq $ha.dataSubdirectory "broker"))) }}
- name: SPOOLTAIL_LISTEN
  value: 0.0.0.0:7474
- name: SPOOLTAIL_GRPC_LISTEN
  value: 0.0.0.0:7443
- name: SPOOLTAIL_GRPC_TLS
  value: {{ ternary "on" "off" (not (empty .Values.bridgeSecretName)) | quote }}
{{- if .Values.bridgeSecretName }}
- name: SPOOLTAIL_GRPC_TLS_CERT
  value: /etc/spooltail/bridge/tls.crt
- name: SPOOLTAIL_GRPC_TLS_KEY
  value: /etc/spooltail/bridge/tls.key
- name: SPOOLTAIL_GRPC_CHECKPOINT_KEYS_FILE
  value: /etc/spooltail/bridge/checkpoints.json
{{- if .Values.brokerAccess }}
- name: SPOOLTAIL_ACCESS_FILE
  value: /etc/spooltail/bridge/access.json
{{- end }}
{{- if .Values.replicaClaim }}
- name: SPOOLTAIL_REPLICA_DIR
  value: /replicas
{{- end }}
{{- if .Values.bridgeProfiles }}
- name: SPOOLTAIL_BRIDGE_PROFILES_FILE
  value: /etc/spooltail/bridge/profiles.json
{{- end }}
{{- end }}
{{- if (.Values.dashboard | default dict).enabled }}
- name: SPOOLTAIL_DASHBOARD
  value: "1"
{{- end }}
{{- end }}

{{- define "spooltail.bridge" -}}
{{- with .Values.bridgeSecretName }}
- name: bridge
  secret:
    secretName: {{ . | quote }}
    defaultMode: 288  # 0440
    items:
      - {key: tls.crt, path: tls.crt}
      - {key: tls.key, path: tls.key}
      - {key: checkpoints.json, path: checkpoints.json}
      {{- if $.Values.brokerAccess }}
      - {key: access.json, path: access.json}
      {{- end }}
      {{- if $.Values.bridgeProfiles }}
      - {key: profiles.json, path: profiles.json}
      {{- end }}
{{- end }}
{{- end }}

{{- define "spooltail.voterDNS" -}}
{{- $ctx := index . 0 -}}
{{- printf "%s-v%d-0.%s-peers.%s.svc.%s" $ctx.Release.Name (index . 1) $ctx.Release.Name $ctx.Release.Namespace $ctx.Values.replication.clusterDomain -}}
{{- end }}
