{{- define "delivery.strategy" -}}
{{- if eq .profile "rolling" -}}
{{- if lt (int .replicas) 2 }}{{ fail "rolling requires at least two replicas" }}{{ end }}
type: RollingUpdate
rollingUpdate: {maxUnavailable: 0, maxSurge: 1}
{{- else if and (has .profile (list "single-writer" "worker")) (eq (int .replicas) 1) -}}
type: Recreate
{{- else -}}
{{ fail "unsupported profile or unsafe replica count" }}
{{- end }}
{{- end }}

{{- define "delivery.checks" -}}
{{- with .Values.deliveryChecks }}
{{- if .enabled }}
{{- if not (regexMatch "^([a-f0-9]{64}|disabled)$" (default "" .policy)) }}{{ fail "missing operator policy values" }}{{ end }}
{{- if not (kindIs "bool" .requireDigest) }}{{ fail "missing image fingerprint mode" }}{{ end }}
{{- if not (regexMatch "^.+@sha256:[a-f0-9]{64}$" .image) }}{{ fail "pin verification image" }}{{ end }}
{{- $image := default $.Values.image $.Values.deliveryImage }}
{{- $candidate := $image }}
{{- if .requireDigest }}
{{- if not (regexMatch "^[^@ ]+@sha256:[a-f0-9]{64}$" $image) }}{{ fail "policy requires an image digest" }}{{ end }}
{{- $candidate = last (splitList "@" $image) }}
{{- end }}
{{- range $step := list "arm" "verify" "restore" }}
---
apiVersion: batch/v1
kind: Job
metadata:
  name: {{ $.Release.Name }}-delivery-{{ $step }}
  annotations:
    helm.sh/hook: {{ index (dict "arm" "pre-upgrade" "verify" "test" "restore" "post-rollback") $step }}
    helm.sh/hook-delete-policy: {{ ternary "before-hook-creation" "before-hook-creation,hook-succeeded" (ne $step "arm") }}
    gantry.jr200-labs.github.io/candidate: {{ $candidate | quote }}
    gantry.jr200-labs.github.io/revision: {{ $.Release.Revision | quote }}
    gantry.jr200-labs.github.io/policy: {{ $.Values.deliveryChecks.policy | quote }}
    gantry.jr200-labs.github.io/strategy: {{ $.Values.deliveryChecks.strategy | quote }}
spec:
  backoffLimit: 0
  activeDeadlineSeconds: 270
  template:
    metadata:
      labels: {gantry.jr200-labs.github.io/check: {{ $.Release.Name }}}
    spec:
      restartPolicy: Never
      {{- with $.Values.deliveryChecks.imagePullSecrets }}
      imagePullSecrets: {{ . | toJson }}
      {{- end }}
      {{- if eq $step "arm" }}
      # Pull and execute the exact candidate before Helm stops the old writer.
      # No application volumes, hook credentials or API token are mounted here.
      initContainers:
        - name: candidate
          image: {{ $image | quote }}
          imagePullPolicy: Always
          command: ["/bin/sh", "-ec", "test -x /usr/local/bin/{{ $.Release.Name }}"]
          securityContext: {allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: {drop: [ALL]}}
      {{- end }}
      automountServiceAccountToken: false
      securityContext: {runAsNonRoot: true, runAsUser: 10001, seccompProfile: {type: RuntimeDefault}}
      containers:
        - name: check
          image: {{ $.Values.deliveryChecks.image | quote }}
          command: [node, -e]
          args:
            - |
              const fs = require("node:fs");
              const https = require("node:https");
              const url = "https://delivery-verifier.delivery-system.svc:8443/{{ $.Release.Namespace }}/{{ $.Release.Name }}";
              const body = JSON.stringify({policy:"{{ $.Values.deliveryChecks.policy }}",step:"{{ $step }}", revision:{{ $.Release.Revision }}, candidate:{{ $candidate | toJson }}});
              const options = {
                method:"POST",signal:AbortSignal.timeout(210000),headers:{"Content-Type":"application/json"},
                cert:fs.readFileSync("/check/tls.crt"),key:fs.readFileSync("/check/tls.key"),ca:fs.readFileSync("/check/ca.crt")
              };
              function check(attempt = 1) {
                const req = https.request(url, options, res => {
                  res.resume();
                  if (res.statusCode !== 204) {
                    console.error("verification returned", res.statusCode);
                    process.exitCode = 1;
                  }
                });
                req.on("error", error => {
                  // A refused connection never reached the verifier.
                  if (error.code === "ECONNREFUSED" && attempt < 12) {
                    setTimeout(() => check(attempt + 1), 1000);
                    return;
                  }
                  console.error(error.message);
                  process.exitCode = 1;
                });
                req.end(body);
              }
              check();
          volumeMounts: [{name: check, mountPath: /check, readOnly: true}]
          securityContext: {allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: {drop: [ALL]}}
      volumes:
        - name: check
          secret:
            secretName: {{ $.Release.Name }}-delivery-check
            items: [{key: tls.key, path: tls.key}, {key: tls.crt, path: tls.crt}, {key: ca.crt, path: ca.crt}]
{{- end }}
{{- end }}
{{- end }}
{{- end }}
