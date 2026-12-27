# Gantry maintenance reference

The operator processes namespaced DeliveryRun requests independently of the
applications being upgraded. Flux owns release reconciliation and Helm
remediation. The operator never restores an entire HelmRelease spec from status.

## Development

Run `cargo fmt --check`, `cargo test --locked` and `python3 tests/charts.py`
with the pinned Rust toolchain, Helm 3 and PyYAML. Run `bazel test //...`
for the CI test targets. The disposable API server test runs separately
with `bash tests/admission.sh`.

## Build and release

Gantry uses the shared GAT Rust and Docker workflows. Change the shared ref
in `.github/.shared-config.yaml` and run `./scripts/sync-shared` to regenerate
callers and build helpers. Run `./scripts/sync-shared-drift-check` to verify.
Keep project-specific targets in `BUILD.bazel`, `.bazel-release` and
`.github/images.yaml`. For local image checks use
`python3 .shared/check-docker-images.py` with Docker Buildx and yq.

Rust CI runs the Bazel checks separately from the Docker builds. The controller
Dockerfile uses a pinned builder and checks startup without cluster credentials.
Configure RUNNER_PROFILES and RUNNER_PROFILE for a GitHub-hosted Ubuntu runner,
DOCKER_IMAGE_PLATFORMS=linux/amd64 and BAZEL_CACHE_WRITE=false. Grant the release
app access to this repository and allow the publishing job to write packages.
Make both GHCR packages public and verify anonymous pulls before installation.

The release publishes gantry and gantry-verifier under ghcr.io/jr200-labs.
Publishing does not install the controller. The operator chart requires
an immutable image digest and defaults to zero replicas without workload
mutation bindings.

## Request contract

Install config/deliveryruns.yaml independently of the application lifetime.
Only an authorized client may create a request. The immutable spec contains
a request ID, opaque origin digest, approval times, target snapshot and
approval digest. Sort JSON keys recursively and compact the spec without
approvalDigest using Go JSON string escaping before hashing. A digest detects
changed inputs. Only admission and authorization establish caller identity.

The operator guards execution with a namespaced Lease, serializes each
underlying resource UID, and treats cluster synchronization as a barrier.
It verifies target identity and checks Flux acknowledgements before reporting
workload and application results. The Event probe verifier is optional.
Metrics, /livez and /readyz are on port 8080. DeliveryRun status retains the
latest successful baseline per target. Older terminal runs expire after seven
days by default. Archive receipts before deleting a CRD.

## Release constraints

The default role handles only named Helm releases. Discovery and cluster
bootstrap require explicit configuration. Set `cluster.secretsRoot` to the bootstrap key of the secrets Kustomization (default `secrets`). The cluster executor has a separate
identity. Keep its source and admission configuration under independent review.
Keep activation disabled until the isolated cluster executor, production admission
policy, Git-driven verification, public browser test, immutable artifact
publication, history migration and rollback rehearsal have passed. Recovery
after external verification failure requires an authorized Git correction.

## Admission rehearsal

Run `bash tests/admission.sh` with the envtest kube-apiserver, etcd and kubectl
binaries (tested with Kubernetes 1.33.0), OpenSSL, Helm, PyYAML and Cargo on PATH.
The test starts disposable loopback services on ports 16443, 22379 and 22380.
It uses a minimal HelmRelease API and simulates Flux acknowledgements. It
does not install Flux or connect to a configured cluster.

For an isolated enabled install, set requester.namespace and requester.name,
then list target namespaces with their allowed releases under targets. Only
the configured requester can submit runs. Admission enforces same-namespace
HelmRelease targets and limits controller changes to reconciliation annotations.
The verifier only uses operator-configured endpoints and credentials.
Both admission policies are cluster-scoped. Install one instance per cluster.
Check policy bindings and denial tests before allowing request traffic.

The image workflow builds both containers on pull requests.
The isolated Kubernetes and Helm suites run separately as described above.
Manual publication requires a protected master branch and reports the verified
GHCR digest in the job summary. Use that digest for rehearsal. Publication
does not install a controller or change any application.

## Ownership and verification

The application controller and optional cluster executor use separate
service accounts. They claim the same lease before listing work, process
one serialized pass and release the lease by resource version. Each write
rechecks the live holder and renewal age. A queued cluster run stops newer
application work. The cluster account may update the two bootstrap specs
only to the exact reviewed objects supplied in cluster.bootstrap. Exclude
the controller namespace and native workloads from discovery.

Named targets are the default. The discovery option grants annotation-only
reconciliation on discovered Flux objects subject to admission. It also
permits reading workload metadata and ConfigMaps, never Secrets. Install
the admission policies before enabling the accounts.
Install `config/gantrypolicies.yaml` alongside the DeliveryRun CRD. The application
controller lists GantryPolicy objects and pairs each with the HelmRelease of
the same namespace and name. Explicit targets constrain RBAC in restricted mode.
The controller records current and last verified evidence in delivery-evidence
ConfigMaps without creating a second run for Git changes. Verification
requires a matching attempt and passing Helm tests. A failed rollback
requires operator intervention. Version requests must match Git values.

Run `helm dependency build charts/application` before rendering the example.
Render examples/third-service.yaml with charts/application and a digest
pinned image. The image needs startup, readiness and liveness endpoints.
For custom pod specs, add gantry-lib to your Chart.yaml dependencies using
the numeric version of a published release.

```yaml
dependencies:
  - name: gantry-lib
    version: "0.2.4"
    repository: oci://ghcr.io/jr200-labs/charts
```

Run `helm dependency build` in your chart. Call `{{ include "delivery.checks" . }}`
at the top level and use `delivery.strategy` with profile and replicas as in
charts/application. The library emits no resources on its own. The reference
chart resolves the same library from the working tree for offline development.
Delivery checks require the independent verifier and per-application TLS client certificates.
The pre-upgrade Job pulls the exact candidate with the configured image
pull secrets. The current probe requires /bin/sh and an executable at
/usr/local/bin/<release name>. It runs without application volumes or tokens.
The post-rollback Job rechecks service health and the restored digest for
30 seconds. Its completion must match the current Helm recovery and the
last verified release, including the Deployment UID. A legacy rollback
without that evidence requires manual recovery verification.
Never install replacement probes before the matching server is available.


## Release artifacts and troubleshooting

Run `scripts/package-charts.sh /tmp/delivery-artifacts` on a clean checkout
to prepare independently versioned Helm archives, the API, the Git revision
and checksums. The shared helm-oci workflow publishes charts/gantry-lib
with the release version on release-published. After the first publication
make the GHCR chart package public and check an anonymous Helm pull. The Git renderer consumes the same chart sources at
the recorded revision. A change to the controller image alone does not
require a new application chart version.

For full configuration admission tests, set DELIVERY_CANDIDATE to the absolute
path of an isolated export containing delivery/generated/releases.yaml,
applications/*.yaml and clusters/prod/{services,secrets}.yaml, then run tests/admission.sh. Run the script again
without this variable to exercise the status and restart scenarios.

The operator reads the application image from inline HelmRelease values
(image or deliveryImage). If deployment.image.tag is set it must agree with
the reference. A successful manual request needs the same Helm
attempt and a ready Deployment with unchanged identity for 30 seconds.
Track gantry_release_verified and gantry_observation_available
by namespace and release. Check the Helm revision, configDigest, request marker,
Deployment UID, generation and digest against delivery-evidence when investigating
a missing verification. A verified deployment cannot establish that a particular
device has reconnected.

To use the platform schemas in the isolated candidate test, set
DELIVERY_FLUX_SCHEMAS to an absolute directory containing only the
HelmRelease and Kustomization CRD YAML files from the intended Flux version.
The test submits the example Helm releases, permits the two reviewed bootstrap
specifications with their API defaults and rejects an unapproved force flag.
It does not start the Flux controllers or execute Helm hooks on cluster nodes.

## Release verifier

The same GAT release publishes ghcr.io/jr200-labs/gantry-verifier alongside
the operator. Pin both by digest. The verifier uses its own process and
service account. Install charts/verifier once in delivery-system.
Render charts/binding per release with its name, namespace, trusted url and issuer.
It grants the verifier read access only to that Deployment, GantryPolicy and endpoint
ConfigMap. Keep these grants platform-controlled. Provide the evidence ledger once
per namespace (set ledger=false for subsequent bindings or operator-owned ledgers).

Applications supply a policy like this.

```yaml
apiVersion: gantry.jr200-labs.github.io/v1alpha1
kind: GantryPolicy
metadata: {name: api, namespace: apps}
spec:
  strategy: single-writer
  verification:
    checks:
      - http: {path: /readyz}
```

Validate spec with config/gantrypolicy-spec.schema.json. Both fingerprint
settings default to true and can be disabled independently.

- `spec.fingerprints.policy` hashes the sorted policy spec in Rust. Changing
  checks triggers a new Helm test even if the application image stays the same.
  With false, checks still run on releases, but editing checks alone does
  not trigger another test or attest the new policy generation.
- `spec.fingerprints.image` requires a SHA-256 digest on the application
  image. With false, hooks compare the full image reference exactly. A
  reused tag cannot establish content identity. Keep the verifier pinned.

Install the binding chart and set the last required HelmRelease
`spec.valuesFrom` entry to `{kind: ConfigMap, name: sample-gantry-values}`
for a release named sample. The binding creates this watched ConfigMap.
The operator writes values.yaml and updates GantryPolicy status. Leave
policy, strategy, candidate and requireDigest out of inline deliveryChecks.
Keep enabled, verifier image and pull secrets inline. An empty projection
blocks rendering until the operator has observed the policy.

Check status.state, observedGeneration and verifiedRevision. With tracking
enabled, verifiedGeneration and imageFingerprint record successful evidence.
The verifier rejects stale policy status. Keep the successful test Job until
the next test so the operator can match its revision and settings even when
the HelmRelease generation stays unchanged. A restore uses the prior chart
and must match the armed baseline.

Use one reviewed origin per target, either http://NAME.NAMESPACE.svc:PORT
or an HTTPS origin on port 443. Paths start with a single slash. The release
hook supplies only a step, revision, policy marker and image identity. All configured checks
must pass. Network checks run first, then browser checks. The hook budget
defaults to 90s and accepts 1s through 120s. Restore adds a mandatory
30-second observation window. Failed network checks get two retries with
short delays except during continuous rollback observation.

| Entry in checks | Behaviour |
| --- | --- |
| `tcp: {port: 8080}` | Connect to the declared internal service port. |
| `http: {path: /live, status: 204}` | GET without following redirects. Status defaults to 200. |
| `json: {path: /state, field: db.ready, equals: true}` | Match status and a typed scalar at a dotted field path. |
| `websocket: {path: /events}` | Open and close a WebSocket on each check. |
| `browser: {path: /, visible: {selector: "#ready"}}` | Open a clean Chromium context and wait for a visible element. |
| `browserContinuity` | Keep one real tab open across replacement and check it again. |

Browser checks require HTTPS. The path defaults to /. Use a CSS selector
or a literal buttonPrefix under visible. An optional session uses the JSON
check format in the browser context. Supply an ingress that authenticates
the verifier when needed. Only a local test harness can inject sign-in code.
The session assertion verifies application state, not the identity of a cookie.

At most one continuity check can hold a tab per target. preservePage rejects
a reload and freshSession opens a second context. Both default to true.
preserveSession requires a session assertion and repeats it on the held tab.
reconnect requires an incoming frame before replacement and a new socket
receiving data on the original protocol, hostname and path after an image
change. Broker ports may change. Both options default to false.
First install checks a fresh session. A lost baseline fails closed on upgrade.

Replace old mode-based profiles together with the chart and image. Run
`npm ci && npm test` in verifier and set CHROMIUM_PATH to run the browser
test outside the Playwright image. After editing profile.ts run `npm run schema`
and commit config/gantrypolicy-spec.schema.json. The tests check schema drift.
Run `python3 tests/charts.py` with Helm 3 to verify chart rendering.
Keep playwright-core and the pinned Noble image at the same version.

For offline reviews, run `node verifier/evidence.ts` with Node 22.18+.
Send a JSON Review object on stdin using the interface in that file.
The caller supplies the trusted receipt hash, commit, stage, artifacts,
profile hashes, required checks and optional current archive inventory.
Each check maps to a sibling JSON file that must pass and match all required
fields. The reviewer remains responsible for establishing evidence provenance.

## Updating the guide

Edit the pages in `docs/`. Run `quarto preview docs` to read them locally
and `quarto render docs --to html` to check the whole site. Changes under
`docs/` on master run the shared Quarto publisher. For the first publication,
check that GitHub Pages serves the root of the gh-pages branch.
