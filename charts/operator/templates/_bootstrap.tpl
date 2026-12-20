{{/* CEL map literals require uniform value types. Preserve heterogeneous
Kubernetes spec types without interpolating unescaped strings into CEL. */}}
{{- define "delivery.cel" -}}
{{- if kindIs "map" . -}}
{{- $pairs := list -}}
{{- range $key, $value := . -}}
{{- $pairs = append $pairs (printf "%s:dyn(%s)" ($key | toJson) (include "delivery.cel" $value)) -}}
{{- end -}}
{{ printf "{%s}" (join "," $pairs) }}
{{- else if kindIs "slice" . -}}
{{- $items := list -}}
{{- range . -}}
{{- $items = append $items (printf "dyn(%s)" (include "delivery.cel" .)) -}}
{{- end -}}
{{ printf "[%s]" (join "," $items) }}
{{- else -}}
{{ toJson . }}
{{- end -}}
{{- end -}}

{{/* A minimal API server leaves absent fields out. Flux defaults force and
substituteFrom.optional to false. Permit exactly those representations. */}}
{{- define "delivery.bootstrapMatch" -}}
{{- $defaulted := deepCopy . -}}
{{- if not (hasKey $defaulted "force") -}}
{{- $_ := set $defaulted "force" false -}}
{{- end -}}
{{- range (dig "postBuild" "substituteFrom" (list) $defaulted) -}}
{{- if not (hasKey . "optional") -}}
{{- $_ := set . "optional" false -}}
{{- end -}}
{{- end -}}
(object.spec == {{ include "delivery.cel" . }} || object.spec == {{ include "delivery.cel" $defaulted }})
{{- end -}}
