import { test } from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtempSync, writeFileSync, rmSync, mkdirSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { review } from "./dist/evidence.js";

test("bind proofs, archive and recovery assertions to the reviewed release", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "receipt-"));
  t.after(() => rmSync(dir, { force: true, recursive: true }));
  mkdirSync(join(dir, "archive"));
  function write(name, data) {
    const raw = JSON.stringify(data);
    writeFileSync(join(dir, name + ".json"), raw);
    return createHash("sha256").update(raw).digest("hex");
  }
  const release = {
    operatorCommit: "commit",
    stage: "active",
    artifacts: { image: "candidate" },
    policies: { a: "hash" },
  };
  const inventory = { blockers: [] };
  const fields = { image: "candidate", existing: true, fresh: true };
  const record = {
    ...release,
    indexSHA256: write("archive/index", inventory),
    checks: { resume: write("resume", { passed: true, ...fields }) },
  };
  const input = {
    ...release,
    inventory,
    receipt: join(dir, "receipt.json"),
    sha256: write("receipt", record),
    checks: { resume: fields },
  };
  review(input);
  for (const change of [
    { stage: "prepared" },
    { operatorCommit: "other" },
    { artifacts: {} },
    { policies: {} },
    { sha256: "bad" },
    { inventory: { blockers: ["busy"] } },
    { checks: {} },
  ])
    assert.throws(() => review({ ...input, ...change }));
  for (const field of ["image", "fresh", "existing", "passed"]) {
    record.checks.resume = write("resume", {
      passed: true,
      ...fields,
      [field]: false,
    });
    assert.throws(
      () => review({ ...input, sha256: write("receipt", record) }),
      /Failed check/,
    );
  }
});
