{{/*
训推一体化平台命名助手（规格 v1.2 第 9 节）。
*/}}

{{- define "traininfer.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "traininfer.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "traininfer.labels" -}}
helm.sh/chart: {{ include "traininfer.chart" . }}
{{ include "traininfer.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: traininfer
{{- with .Values.global.labels }}
{{- toYaml . }}
{{- end }}
{{- end -}}

{{- define "traininfer.selectorLabels" -}}
app.kubernetes.io/name: {{ include "traininfer.fullname" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "traininfer.console.labels" -}}
{{ include "traininfer.labels" . }}
app.kubernetes.io/component: console
{{- end -}}

{{- define "traininfer.console.selectorLabels" -}}
{{ include "traininfer.selectorLabels" . }}
app.kubernetes.io/component: console
{{- end -}}

{{- define "traininfer.operator.labels" -}}
{{ include "traininfer.labels" . }}
app.kubernetes.io/component: operator
{{- end -}}

{{- define "traininfer.operator.selectorLabels" -}}
{{ include "traininfer.selectorLabels" . }}
app.kubernetes.io/component: operator
{{- end -}}

{{- define "traininfer.gateway.labels" -}}
{{ include "traininfer.labels" . }}
app.kubernetes.io/component: gateway
{{- end -}}

{{- define "traininfer.gateway.selectorLabels" -}}
{{ include "traininfer.selectorLabels" . }}
app.kubernetes.io/component: gateway
{{- end -}}

{{- define "traininfer.kubeApiServer.labels" -}}
{{ include "traininfer.labels" . }}
app.kubernetes.io/component: kube-api-server
{{- end -}}

{{- define "traininfer.kubeApiServer.selectorLabels" -}}
{{ include "traininfer.selectorLabels" . }}
app.kubernetes.io/component: kube-api-server
{{- end -}}

{{- define "traininfer.tidalController.labels" -}}
{{ include "traininfer.labels" . }}
app.kubernetes.io/component: tidal-controller
{{- end -}}

{{- define "traininfer.tidalController.selectorLabels" -}}
{{ include "traininfer.selectorLabels" . }}
app.kubernetes.io/component: tidal-controller
{{- end -}}

{{- define "traininfer.loadSignalWriter.labels" -}}
{{ include "traininfer.labels" . }}
app.kubernetes.io/component: load-signal-writer
{{- end -}}

{{- define "traininfer.loadSignalWriter.selectorLabels" -}}
{{ include "traininfer.selectorLabels" . }}
app.kubernetes.io/component: load-signal-writer
{{- end -}}

{{/*
operator 使用的 ServiceAccount（潮汐决策经 kubectl 发布指令）。
*/}}
{{- define "traininfer.operator.serviceAccountName" -}}
{{- if .Values.operator.rbac.create -}}
{{- printf "%s-operator" (include "traininfer.fullname" .) -}}
{{- else -}}
default
{{- end -}}
{{- end -}}

{{/*
kube-api-server 使用的 ServiceAccount（console 经此以原生 client-go 操作集群）。
未配置 serviceAccountName 时使用 chart 创建的同名 SA；留空则回退 default。
*/}}
{{- define "traininfer.kubeApiServer.serviceAccountName" -}}
{{- if .Values.kubeApiServer.serviceAccountName -}}
{{- .Values.kubeApiServer.serviceAccountName -}}
{{- else -}}
{{- printf "%s-kube-api-server" (include "traininfer.fullname" .) -}}
{{- end -}}
{{- end -}}

{{/*
tidal-controller 使用的 ServiceAccount（常驻 reconciler，watch Deployment 做潮汐伸缩）。
未配置 serviceAccountName 时使用 chart 创建的同名 SA。
*/}}
{{- define "traininfer.tidalController.serviceAccountName" -}}
{{- if .Values.tidalController.serviceAccountName -}}
{{- .Values.tidalController.serviceAccountName -}}
{{- else -}}
{{- printf "%s-tidal-controller" (include "traininfer.fullname" .) -}}
{{- end -}}
{{- end -}}

{{/*
load-signal-writer 使用的 ServiceAccount（读网关 metrics、写目标 Deployment 注解）。
未配置 serviceAccountName 时使用 chart 创建的同名 SA。
*/}}
{{- define "traininfer.loadSignalWriter.serviceAccountName" -}}
{{- if .Values.loadSignalWriter.serviceAccountName -}}
{{- .Values.loadSignalWriter.serviceAccountName -}}
{{- else -}}
{{- printf "%s-load-signal-writer" (include "traininfer.fullname" .) -}}
{{- end -}}
{{- end -}}

{{/*
imagePullSecrets 片段。
*/}}
{{- define "traininfer.imagePullSecrets" -}}
{{- with .Values.imagePullSecrets }}
imagePullSecrets:
{{- toYaml . }}
{{- end }}
{{- end -}}
