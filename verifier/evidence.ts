// Dependency-free so an offline reviewer can run the source from a pinned commit.
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { isDeepStrictEqual } from "node:util";

interface Review {
  receipt: string;
  sha256: string;
  operatorCommit: string;
  stage: string;
  artifacts: Record<string, string>;
  policies: Record<string, string>;
  checks: Record<string, Record<string, true | string>>;
  inventory?: Record<string, unknown>;
}

function checked(path: string, digest: string) {
  const bytes = readFileSync(path);
  if (createHash("sha256").update(bytes).digest("hex") !== digest)
    throw Error("Digest mismatch for " + path);
  return JSON.parse(bytes.toString("utf8"));
}

export function review(input: Review) {
  const record = checked(input.receipt, input.sha256);
  const dir = dirname(input.receipt);
  if (
    !input.operatorCommit ||
    !input.stage ||
    record.operatorCommit !== input.operatorCommit ||
    record.stage !== input.stage ||
    !isDeepStrictEqual(record.artifacts, input.artifacts) ||
    !isDeepStrictEqual(record.policies, input.policies)
  )
    throw Error("Release mismatch");
  if (input.inventory) {
    const index = checked(
      join(dir, "archive", "index.json"),
      record.indexSHA256,
    );
    if (
      !isDeepStrictEqual(input.inventory, index) ||
      !Array.isArray(index.blockers) ||
      index.blockers.length
    )
      throw Error("Unfinished or changed work");
  }
  if (!Object.keys(input.checks).length) throw Error("No checks");
  for (const [name, fields] of Object.entries(input.checks)) {
    if (!/^[a-zA-Z][a-zA-Z0-9_-]*$/.test(name))
      throw Error("Invalid check name");
    const proof = checked(join(dir, name + ".json"), record.checks[name]);
    if (
      proof.passed !== true ||
      Object.entries(fields).some(([key, value]) => proof[key] !== value)
    )
      throw Error("Failed check " + name);
  }
}
if (process.argv[1] === import.meta.filename)
  review(JSON.parse(readFileSync(0, "utf8")));
