import { z } from "zod";
import { profiles } from "./dist/profile.js";
import { writeFileSync, readFileSync } from "node:fs";
import assert from "node:assert/strict";

const path = new URL(
  "../config/gantrypolicy-spec.schema.json",
  import.meta.url,
);
const schema = z.toJSONSchema(
  z.strictObject({
    fingerprints: z
      .strictObject({
        policy: z.boolean().optional(),
        image: z.boolean().optional(),
      })
      .optional(),
    strategy: z.enum(["single-writer", "worker", "rolling"]),
    verification: profiles.element.shape.verification,
  }),
  {
    target: "draft-7",
    io: "input",
    reused: "ref",
  },
);
if (process.argv.includes("--write"))
  writeFileSync(path, JSON.stringify(schema, null, 2) + "\n");
else
  assert.deepEqual(
    JSON.parse(readFileSync(path, "utf8")),
    schema,
    "Regenerate the verifier schema with npm run schema",
  );
