{{- define "accugate.fullname" -}}
{{- if not (regexMatch "^[a-z]([a-z0-9-]*[a-z0-9])?$" .Release.Name) -}}
{{- fail "AccuGate release names must start with a lowercase letter and contain only letters, digits, and hyphens" -}}
{{- end -}}
{{- .Release.Name -}}
{{- end -}}

{{- define "accugate.selectorLabels" -}}
app.kubernetes.io/name: accugate
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end -}}

{{- define "accugate.config" -}}
{{- $config := deepCopy .Values.config -}}
{{- $_ := set $config.server "listen" ":9091" -}}
{{- if not $config.groups -}}
{{- $_ := set $config "groups" (dict "batch-jobs" (dict "token_env" "BATCH_TOKEN" "counter_mode" "delta")) -}}
{{- end -}}
{{- toYaml $config -}}
{{- end -}}
