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

{{- define "accugate.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "accugate.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "accugate.groups" -}}
{{- if .Values.config.groups -}}
{{- toYaml .Values.config.groups -}}
{{- else -}}
{{- toYaml (dict "batch-jobs" (dict "token_env" "BATCH_TOKEN" "counter_mode" "delta")) -}}
{{- end -}}
{{- end -}}

{{- define "accugate.config" -}}
{{- $config := deepCopy .Values.config -}}
{{- $_ := set $config.server "listen" ":9091" -}}
{{- $_ := set $config "groups" (include "accugate.groups" . | fromYaml) -}}
{{- if .Values.tls.enabled -}}
{{- $tls := dict "cert_file" "/etc/accugate/tls/tls.crt" "key_file" "/etc/accugate/tls/tls.key" "client_auth" .Values.tls.clientAuth -}}
{{- if ne .Values.tls.clientAuth "none" -}}
{{- $_ := set $tls "client_ca_file" "/etc/accugate/tls/ca.crt" -}}
{{- end -}}
{{- $_ := set $config.server "tls" $tls -}}
{{- end -}}
{{- toYaml $config -}}
{{- end -}}

{{- define "accugate.scheme" -}}
{{- if .Values.tls.enabled -}}HTTPS{{- else -}}HTTP{{- end -}}
{{- end -}}
