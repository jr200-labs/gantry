import { z } from "zod";
import { profiles } from "./dist/profile.js";
import { writeFileSync, readFileSync } from "node:fs";
import assert from "node:assert/strict";

const path = new URL("../charts/verifier/values.schema.json", import.meta.url);
const schema = z.toJSONSchema(z.object({ profiles }), {
  target: "draft-7",
  io: "input",
  reused: "ref",
});
if (process.argv.includes("--write"))
  writeFileSync(path, JSON.stringify(schema, null, 2) + "\n");
else
  assert.deepEqual(
    JSON.parse(readFileSync(path, "utf8")),
    schema,
    "Regenerate the verifier schema with npm run schema",
  );
