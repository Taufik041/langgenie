{{- define "langgenie.name" -}}
{{- if contains "langgenie" .Release.Name }}{{ .Release.Name }}{{ else }}{{ .Release.Name }}-langgenie{{ end }}
{{- end }}

{{/* the labels that select a component's pods: (list $ "gateway") */}}
{{- define "langgenie.selector" -}}
app.kubernetes.io/name: langgenie
app.kubernetes.io/instance: {{ (index . 0).Release.Name }}
app.kubernetes.io/component: {{ index . 1 }}
{{- end }}

{{- define "langgenie.labels" -}}
{{ include "langgenie.selector" . }}
app.kubernetes.io/managed-by: {{ (index . 0).Release.Service }}
helm.sh/chart: {{ printf "%s-%s" (index . 0).Chart.Name (index . 0).Chart.Version }}
{{- end }}

{{- define "langgenie.speechUrl" -}}
{{- if .Values.speech.url }}{{ .Values.speech.url }}
{{- else if .Values.vllm.enabled }}http://{{ include "langgenie.name" . }}-vllm/v1
{{- else }}http://{{ include "langgenie.name" . }}-model:9000/v1
{{- end }}
{{- end }}

{{- define "langgenie.secretEnv" -}}
{{- $root := index . 0 -}}
{{- range slice . 1 }}
- name: {{ . }}
  valueFrom: { secretKeyRef: { name: {{ $root.Values.existingSecret }}, key: {{ . }} } }
{{- end }}
{{- end }}

{{- define "langgenie.containerSecurity" -}}
allowPrivilegeEscalation: false
capabilities: { drop: [ALL] }
{{- end }}

{{- define "langgenie.pullSecrets" -}}
{{- with .Values.images.pullSecrets }}
imagePullSecrets: {{ toJson . }}
{{- end }}
{{- end }}
