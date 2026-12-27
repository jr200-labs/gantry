#!/usr/bin/env bash
# Run exclusively against a disposable local API server. Requires envtest binaries on PATH.
set -euo pipefail
cd "$(dirname "$0")/.."
dir=$(mktemp -d)
export KUBECONFIG="$dir/client"
cleanup() {
  if [[ -n ${api:-} ]]; then kill "$api" 2>/dev/null || true; wait "$api" || true; fi
  if [[ -n ${db:-} ]]; then kill "$db" 2>/dev/null || true; fi
  wait || true
  rm -rf "$dir"
}
trap cleanup EXIT
openssl genrsa -out "$dir/key" 2048 2>/dev/null
echo "$(openssl rand -hex 32),tester,1,system:masters" >"$dir/token"
openssl rand -hex 32 >"$dir/operator"
echo "$(cat "$dir/operator"),system:serviceaccount:control:gantry,2,system:serviceaccounts" >>"$dir/token"
openssl req -new -x509 -nodes -days 1 -subj '/CN=localhost' -addext 'subjectAltName=IP:127.0.0.1' -addext 'basicConstraints=critical,CA:FALSE' -keyout "$dir/server.key" -out "$dir/server.crt" 2>/dev/null
etcd --data-dir "$dir/db" --listen-client-urls http://127.0.0.1:22379 --advertise-client-urls http://127.0.0.1:22379 --listen-peer-urls http://127.0.0.1:22380 >"$dir/etcd.log" 2>&1 &
db=$!
kube-apiserver --etcd-servers=http://127.0.0.1:22379 --bind-address=127.0.0.1 --secure-port=16443 --cert-dir="$dir" --tls-cert-file="$dir/server.crt" --tls-private-key-file="$dir/server.key" \
  --authorization-mode=RBAC --token-auth-file="$dir/token" --service-account-issuer=https://example.org \
  --service-account-key-file="$dir/key" --service-account-signing-key-file="$dir/key" --service-cluster-ip-range=10.0.0.0/24 >"$dir/api.log" 2>&1 &
api=$!
k() { kubectl --server=https://127.0.0.1:16443 --insecure-skip-tls-verify --token="$(head -1 "$dir/token" | cut -d, -f1)" "$@"; }
for i in {1..60}; do
  kill -0 "$api" || { tail "$dir/api.log"; exit 1; }
  k get --raw=/readyz >/dev/null 2>&1 && break
  sleep 1
done
k create ns apps
k create ns agents
k create ns flux-system
k create ns control
k create -f config/deliveryruns.yaml
k create -f config/gantrypolicies.yaml
k wait --for=condition=Established crd/gantrypolicies.gantry.jr200-labs.github.io
if [[ -n ${DELIVERY_FLUX_SCHEMAS:-} ]]; then
  : "${DELIVERY_CANDIDATE:?real schemas require a candidate}"
  k create -f "$DELIVERY_FLUX_SCHEMAS"
  k wait --for=condition=Established crd/helmreleases.helm.toolkit.fluxcd.io crd/kustomizations.kustomize.toolkit.fluxcd.io
else
k create -f - <<'YAML'
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata: {name: helmreleases.helm.toolkit.fluxcd.io}
spec:
  group: helm.toolkit.fluxcd.io
  scope: Namespaced
  names: {kind: HelmRelease, plural: helmreleases, singular: helmrelease}
  versions:
    - name: v2
      served: true
      storage: true
      subresources: {status: {}}
      schema:
        openAPIV3Schema:
          type: object
          properties:
            spec: {type: object, x-kubernetes-preserve-unknown-fields: true}
            status: {type: object, x-kubernetes-preserve-unknown-fields: true}
YAML
k wait --for=condition=Established crd/helmreleases.helm.toolkit.fluxcd.io crd/deliveryruns.gantry.jr200-labs.github.io
cat >"$dir/cluster.yaml" <<'YAML'
cluster:
  enabled: true
  bootstrap:
    services: {path: ./services}
    secrets: {path: ./secrets}
YAML
sed -e 's/helmreleases/kustomizations/g' -e 's/helmrelease/kustomization/g' -e 's/HelmRelease/Kustomization/g' -e 's/helm.toolkit/kustomize.toolkit/g' -e 's/name: v2/name: v1/' < <(sed -n '/^apiVersion: apiextensions/,/^YAML$/{ /^YAML$/!p; }' "$0") | k create -f -
fi
if [[ -n ${DELIVERY_CANDIDATE:-} ]]; then
OUT=$(realpath "$DELIVERY_CANDIDATE")
k create ns delivery-system

python3 - "$OUT" >"$dir/render" <<'PY'
import subprocess,yaml,sys,pathlib
root=pathlib.Path(sys.argv[1])
for r in yaml.safe_load_all((root/'delivery/generated/releases.yaml').read_text()):
 n=r['metadata']['namespace']
 docs=list(yaml.safe_load_all(subprocess.check_output(['helm','template',r['metadata']['name'],str(root/r['spec']['chart']['spec']['chart']),'-n',n,'-f','-'],input=yaml.safe_dump(r['spec']['values']).encode())))
 for d in docs:
  if d['kind'] not in ('ClusterRole','ClusterRoleBinding','ValidatingAdmissionPolicy','ValidatingAdmissionPolicyBinding'):
   d['metadata'].setdefault('namespace',n)
 print(yaml.safe_dump_all(docs,explicit_start=True))
PY
k create -f "$OUT/delivery/generated/releases.yaml"
for manifest in "$OUT"/applications/*.yaml; do
  k create -f "$manifest"
done
k create -f "$dir/render"
sleep 3
k --as=system:serviceaccount:delivery-system:gantry-cluster create -f "$OUT/clusters/prod/services.yaml"
k --as=system:serviceaccount:delivery-system:gantry-cluster create -f "$OUT/clusters/prod/secrets.yaml"
if k --as=system:serviceaccount:delivery-system:gantry-cluster -n flux-system patch kustomization services --type=merge -p '{"spec":{"force":true}}' >"$dir/unsafe" 2>&1; then
  echo "Unreviewed bootstrap change was admitted" >&2
  exit 1
fi
grep -q 'Bootstrap must match' "$dir/unsafe"
k get validatingadmissionpolicies -o json |python3 -c 'import json,sys; assert not any(i.get("status",{}).get("typeChecking",{}).get("expressionWarnings") for i in json.load(sys.stdin)["items"])'
exit 0
fi
helm template demo charts/operator -n control -f "$dir/cluster.yaml" --set "image=example.org/test@sha256:$(printf '%064d' 1),enabled=true,requester.namespace=apps,requester.name=client,targets[0].namespace=apps,targets[0].releases[0]=sample" | python3 -c 'import sys,yaml
docs=list(yaml.safe_load_all(sys.stdin))
for d in docs:
    if d["kind"] in ("ServiceAccount","Lease","Role","RoleBinding","Deployment"):
        d["metadata"].setdefault("namespace","control")
print(yaml.safe_dump_all(docs))' | k create -f -
k create -f - <<'YAML'
apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata: {name: sample, namespace: apps}
spec: {interval: 1m}
YAML
sleep 3
operator() { k -n apps --as=system:serviceaccount:control:gantry "$@"; }
client() { k -n apps --as=system:serviceaccount:apps:client "$@"; }
deny() {
  if "$@" >"$dir/error" 2>&1; then echo "unexpected success $*"; exit 1; fi
  grep -Ei 'forbidden|denied request|immutable' "$dir/error" || { cat "$dir/error"; exit 1; }
}
cluster() { k --as=system:serviceaccount:control:gantry-cluster "$@"; }
cat >"$dir/root" <<'YAML'
apiVersion: kustomize.toolkit.fluxcd.io/v1
kind: Kustomization
metadata: {name: services, namespace: flux-system}
spec: {path: ./services}
YAML
deny operator patch helmrelease sample --type=merge -p '{"spec":{"interval":"2s"}}'
sed 's|./services|./other|' "$dir/root" >"$dir/bad"
deny cluster create -f "$dir/bad"
cluster create -f "$dir/root"
deny cluster -n flux-system patch kustomization services --type=merge -p '{"spec":{"path":"./other"}}'
cluster -n apps annotate helmrelease sample gantry.jr200-labs.github.io/cluster-rollout=example
operator annotate helmrelease sample reconcile.fluxcd.io/requestedAt=now
deny operator patch helmrelease sample --type=merge -p '{"spec":{"interval":"1s"}}'
deny operator annotate helmrelease sample arbitrary=value
deny operator label helmrelease sample arbitrary=value
deny client annotate helmrelease sample reconcile.fluxcd.io/requestedAt=other
cat >"$dir/run" <<YAML
apiVersion: gantry.jr200-labs.github.io/v1alpha1
kind: DeliveryRun
metadata: {name: c-1, namespace: apps}
spec:
  requestID: C-1
  originDigest: sha256:$(printf '%064d' 1)
  approvalDigest: sha256:$(printf '%064d' 2)
  approvedAt: "2026-01-02T01:00:00Z"
  expiresAt: "2026-01-02T01:05:00Z"
  target:
    name: sample
    namespace: apps
    uid: abc
    generation: 1
    driver: flux
    resource: {apiVersion: helm.toolkit.fluxcd.io/v2, kind: HelmRelease, namespace: apps, name: sample}
YAML
deny k create -f "$dir/run"
sed 's/name: sample/name: other/g' "$dir/run" >"$dir/other"
deny client create -f "$dir/other"
client create -f "$dir/run"
deny client delete deliveryrun c-1
deny k -n apps patch deliveryrun c-1 --type=merge -p '{"spec":{"requestID":"C-2"}}'
k -n apps get helmrelease sample -o json >"$dir/release.json"
python3 - "$dir" <<'PY'
from datetime import datetime, timedelta, timezone
import hashlib, json, pathlib, sys, yaml
root = pathlib.Path(sys.argv[1])
metadata = json.loads((root/'release.json').read_text())['metadata']
run = yaml.safe_load((root/'run').read_text())
run['metadata']['name'] = 'c-2'
spec = run['spec']
del spec['approvalDigest']
now = datetime.now(timezone.utc).replace(microsecond=0)
spec.update(requestID='C-2',approvedAt=now.isoformat(),expiresAt=(now+timedelta(minutes=5)).isoformat())
spec['target'].update(uid=metadata['uid'],generation=metadata['generation'])
spec['approvalDigest'] = 'sha256:' + hashlib.sha256(json.dumps(spec,sort_keys=True,separators=(',',':')).encode()).hexdigest()
(root/'valid.json').write_text(json.dumps(run))
PY
client create -f "$dir/valid.json"
DELIVERY_ENVTEST="$dir" cargo test --locked --test admission -- --ignored
# Simulate the external Flux controller after a restart. Stale Ready cannot complete the run.
stamp=$(k -n apps get helmrelease sample -o 'go-template={{index .metadata.annotations "reconcile.fluxcd.io/requestedAt"}}')
test -n "$stamp" && test "$stamp" != now
for ack in stale "$stamp"; do
  k -n apps patch helmrelease sample --subresource=status --type=merge -p \
    "{\"status\":{\"lastHandledReconcileAt\":\"$ack\",\"lastAttemptedRevision\":\"1.0.0\",\"observedGeneration\":1,\"conditions\":[{\"type\":\"Ready\",\"status\":\"True\",\"observedGeneration\":1}]}}"
  DELIVERY_ENVTEST="$dir" ACK="$ack" cargo test --locked --test admission -- --ignored
  test "$(k -n apps get helmrelease sample -o 'go-template={{index .metadata.annotations "reconcile.fluxcd.io/requestedAt"}}')" = "$stamp"
done
