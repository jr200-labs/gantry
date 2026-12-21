import { test } from "node:test";
import assert from "node:assert/strict";
import { authorized, matchesImage, ready, validate } from "./dist/gate.js";

const digest = "sha256:" + "a".repeat(64);
const attempt = { revision: 5, candidate: digest, step: "verify" };
test("client certificate is restricted to one namespace and application", () => {
  const cert = { subjectaltname: "DNS:sample-delivery-check.agents.svc" };
  assert.ok(authorized("/agents/sample", cert));
  assert.ok(!authorized("/apps/dashboard", cert));
  assert.ok(!authorized("/other/sample", cert));
  assert.ok(!authorized("/agents/sample", {}));
});
test("restart, replay and conflict fail closed while first install is permitted", () => {
  assert.equal(validate(attempt), 409);
  assert.equal(validate({ ...attempt, revision: 1 }), 0);
  assert.equal(validate({ ...attempt, step: "arm" }), 0);
  assert.equal(validate(attempt, attempt), 0);
  assert.equal(
    validate({ ...attempt, step: "arm" }, { ...attempt, done: true }),
    409,
  );
  assert.equal(validate({ ...attempt, revision: 4 }, attempt), 409);
  assert.equal(
    validate({ ...attempt, candidate: "sha256:" + "b".repeat(64) }, attempt),
    409,
  );
  for (const invalid of [
    null,
    {},
    { ...attempt, revision: 0 },
    { ...attempt, candidate: "latest" },
  ])
    assert.equal(validate(invalid), 400);
});
test("old image, stale status, extra writers and terminating deployments fail", () => {
  const d = {
    metadata: { generation: 3 },
    spec: {
      replicas: 1,
      template: {
        spec: { containers: [{ name: "app", image: "app:v1@" + digest }] },
      },
    },
    status: {
      observedGeneration: 3,
      readyReplicas: 1,
      availableReplicas: 1,
      updatedReplicas: 1,
      replicas: 1,
    },
  };
  assert.ok(ready(d, "app", digest));
  assert.ok(!ready(d, "app", "sha256:" + "b".repeat(64)));
  for (const patch of [
    { observedGeneration: 2 },
    { replicas: 2 },
    { readyReplicas: 0 },
    { availableReplicas: 0 },
    { updatedReplicas: 0 },
  ]) {
    assert.ok(
      !ready({ ...d, status: { ...d.status, ...patch } }, "app", digest),
    );
  }
  d.metadata.deletionTimestamp = "now";
  assert.ok(!ready(d, "app", digest));
});

test("a repair exception is limited to the recorded baseline, attempt and time", async () => {
  const { repairAllowed } = await import("./dist/gate.js");
  const now = Date.now();
  const grant = {
    ...attempt,
    previous: "old",
    approval: "reviewed-change",
    issuedAt: new Date(now - 1000).toISOString(),
    expiresAt: new Date(now + 60000).toISOString(),
  };
  assert.ok(repairAllowed(grant, attempt, "old", now));
  assert.ok(!repairAllowed(grant, attempt, "other", now));
  assert.ok(!repairAllowed(grant, attempt, "old", now + 65000));
  assert.ok(!repairAllowed(grant, { ...attempt, revision: 7 }, "old", now));
  assert.ok(
    !repairAllowed(
      { ...grant, expiresAt: new Date(now + 3600000).toISOString() },
      attempt,
      "old",
      now,
    ),
  );
});

test("restore requires the pinned pre-upgrade image and an older chart", () => {
  const before = "sha256:" + "b".repeat(64);
  const prior = { ...attempt, previous: "app:v1@" + before };
  const restore = { step: "restore", revision: 4, candidate: before };
  assert.equal(validate(restore, prior), 0);
  assert.equal(validate(restore), 409);
  assert.equal(validate({ ...restore, revision: 5 }, prior), 409);
  assert.equal(validate({ ...restore, candidate: digest }, prior), 409);
});

test("tag-only candidates require opt-out and match the full reference", () => {
  const arm = { ...attempt, step: "arm", candidate: "example/api:v1" };
  assert.equal(validate(arm), 400);
  assert.equal(validate(arm, undefined, false), 0);
  assert.ok(matchesImage("example/api:v1", arm.candidate));
  assert.ok(!matchesImage("other/example/api:v1", arm.candidate));
});
