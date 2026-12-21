import type { Target, State, Attempt, Deployment } from "./types.js";
import { request } from "node:https";
import { readFileSync } from "node:fs";

export function authorized(path: string, cert: { subjectaltname?: string }) {
  const [, ns, name] = path.split("/");
  return (
    cert?.subjectaltname === "DNS:" + name + "-delivery-check." + ns + ".svc"
  );
}

export function matchesImage(image: string | undefined, candidate: string) {
  return /^sha256:[a-f0-9]{64}$/.test(candidate)
    ? image?.endsWith("@" + candidate) === true
    : image === candidate;
}

export function ready(
  deployment: Deployment,
  name: string,
  digest: string,
  strategy = "single-writer",
) {
  const { metadata, spec, status } = deployment;
  const matches = spec.template.spec.containers.filter((c) => c.name === name);
  return (
    matches.length === 1 &&
    matchesImage(matches[0].image, digest) &&
    Number.isSafeInteger(metadata.generation) &&
    metadata.generation === status?.observedGeneration &&
    (strategy === "rolling"
      ? Number.isSafeInteger(spec.replicas) && spec.replicas >= 2
      : spec.replicas === 1) &&
    status.updatedReplicas === spec.replicas &&
    status.readyReplicas === spec.replicas &&
    status.availableReplicas === spec.replicas &&
    status.replicas === spec.replicas &&
    !metadata.deletionTimestamp
  );
}

async function resource<T>(path: string, signal?: AbortSignal): Promise<T> {
  const read = (name: string) =>
    readFileSync("/var/run/secrets/kubernetes.io/serviceaccount/" + name);
  return new Promise((resolve, reject) => {
    request(
      "https://kubernetes.default.svc" + path,
      {
        signal: AbortSignal.any([
          AbortSignal.timeout(8000),
          ...(signal ? [signal] : []),
        ]),
        ca: read("ca.crt"),
        headers: { Authorization: "Bearer " + read("token").toString().trim() },
      },
      (res) => {
        let data = "";
        res.on("data", (part) => {
          data += part;
          if (data.length > 4194304)
            res.destroy(Error("oversized API response"));
        });
        res.on("error", reject);
        res.on("end", () => {
          try {
            if (res.statusCode !== 200) throw Error("resource unavailable");
            resolve(JSON.parse(data));
          } catch (e) {
            reject(e);
          }
        });
      },
    )
      .on("error", reject)
      .end();
  });
}

export async function inspectDeployment(
  target: Target,
  digest?: string,
  signal?: AbortSignal,
) {
  const deployment = await resource<Deployment>(
    "/apis/apps/v1/namespaces/" +
      target.namespace +
      "/deployments/" +
      target.name,
    signal,
  );
  if (digest && !ready(deployment, target.name, digest, target.strategy))
    throw Error("candidate unavailable");
  const matches = deployment.spec.template.spec.containers.filter(
    (c) => c.name === target.name,
  );
  if (matches.length !== 1 || !matches[0].image) throw Error("missing image");
  return matches[0].image;
}

export async function readPolicy(namespace: string, name: string) {
  const [policy, endpoint] = await Promise.all([
    resource<{
      metadata: { deletionTimestamp?: string; generation: number };
      status?: { observedGeneration: number; policyFingerprint?: string };
      spec: {
        strategy: string;
        verification: unknown;
        fingerprints?: { image?: boolean; policy?: boolean };
      };
    }>(
      "/apis/gantry.jr200-labs.github.io/v1alpha1/namespaces/" +
        namespace +
        "/gantrypolicies/" +
        name,
    ),
    resource<{ data: { url: string } }>(
      "/api/v1/namespaces/" +
        namespace +
        "/configmaps/" +
        name +
        "-gantry-endpoint",
    ),
  ]);
  if (policy.metadata.deletionTimestamp) throw Error("policy being deleted");
  const pin =
    policy.spec.fingerprints?.policy === false
      ? "disabled"
      : policy.status?.policyFingerprint;
  if (!pin || policy.status?.observedGeneration !== policy.metadata.generation)
    throw Error("stale policy status");
  return { spec: policy.spec, url: endpoint.data.url, pin };
}

export function validate(body: unknown, prior?: State, requireDigest = true) {
  if (!body || typeof body !== "object") return 400;
  const { step, revision, candidate } = body as Partial<Attempt>;
  if (
    typeof revision !== "number" ||
    typeof step !== "string" ||
    !Number.isSafeInteger(revision) ||
    revision < 1 ||
    typeof candidate !== "string" ||
    (!/^sha256:[a-f0-9]{64}$/.test(candidate) &&
      ((requireDigest && step !== "restore") ||
        !/^[a-zA-Z0-9_.:/-]+(?::[a-zA-Z0-9_.-]+|@sha256:[a-f0-9]{64})$/.test(
          candidate,
        ))) ||
    !["arm", "verify", "restore"].includes(step)
  )
    return 400;
  if (step === "restore")
    return prior &&
      matchesImage(prior.previous, candidate) &&
      revision < prior.revision
      ? 0
      : 409;
  const same = prior?.revision === revision && prior.candidate === candidate;
  if (
    prior &&
    (prior.revision > revision || (prior.revision === revision && !same))
  )
    return 409;
  if (step === "arm" && revision === 1) return 409;
  if (step === "verify" && revision !== 1 && !same) return 409;
  if (same && step === "arm") return prior.done ? 409 : 204;
  return 0;
}

// Repair exceptions are mounted independently by the release authority.
// A request body cannot supply or extend one.
export function repairAllowed(
  grant: Attempt & {
    approval: string;
    previous: string;
    issuedAt: string;
    expiresAt: string;
  },
  attempt: Attempt,
  previous: string | undefined,
  now = Date.now(),
) {
  if (
    !grant ||
    !previous ||
    grant.previous !== previous ||
    grant.revision !== attempt.revision ||
    grant.candidate !== attempt.candidate ||
    typeof grant.approval !== "string" ||
    !grant.approval.trim()
  )
    return false;
  const issued = Date.parse(grant.issuedAt),
    expires = Date.parse(grant.expiresAt);
  return issued <= now && now < expires && expires - issued <= 30 * 60 * 1000;
}
