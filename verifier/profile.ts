import { z } from "zod";
import type { Target } from "./types.js";
const id = z.string().regex(/^[a-z][a-z0-9-]{0,39}$/);
const path = z
  .string()
  .max(512)
  .regex(/^\/([a-zA-Z0-9_.~-][a-zA-Z0-9_.~/-]*)?$/);
const status = z.number().int().min(100).max(599).default(200);
const json = z.strictObject({
  path,
  status,
  field: z.string().regex(/^[a-zA-Z0-9_-]+(\.[a-zA-Z0-9_-]+)*$/),
  equals: z.union([z.string(), z.number(), z.boolean(), z.null()]),
});
const visible = z.union([
  z.strictObject({ selector: z.string().trim().min(1).max(256) }),
  z.strictObject({ buttonPrefix: z.string().trim().min(1).max(128) }),
]);
const browser = z.strictObject({
  path: path.default("/"),
  visible,
  session: json.optional(),
});
const continuity = browser.extend({
  require: z
    .strictObject({
      reconnect: z.boolean().default(false),
      preservePage: z.boolean().default(true),
      freshSession: z.boolean().default(true),
      preserveSession: z.boolean().default(false),
    })
    .default({
      reconnect: false,
      preservePage: true,
      freshSession: true,
      preserveSession: false,
    }),
});
const probe = z.union([
  z.strictObject({
    tcp: z.strictObject({ port: z.number().int().min(1).max(65535) }),
  }),
  z.strictObject({ http: z.strictObject({ path, status }) }),
  z.strictObject({ json }),
  z.strictObject({ websocket: z.strictObject({ path }) }),
  z.strictObject({ browser }),
  z.strictObject({ browserContinuity: continuity }),
]);
export const profiles = z
  .array(
    z.strictObject({
      name: id,
      namespace: id,
      url: z.string().max(512),
      verification: z.strictObject({
        timeout: z
          .string()
          .regex(/^([1-9]|[1-9][0-9]|1[01][0-9]|120)s$/)
          .default("90s"),
        checks: z.array(probe).min(1).max(16),
      }),
    }),
  )
  .min(1);
export type Profile = z.infer<typeof profiles>[number];
export type JsonCheck = z.infer<typeof json>;
export type BrowserCheck = z.infer<typeof browser>;
export type Continuity = z.infer<typeof continuity>;
export function loadTargets(input: unknown) {
  const targets = new Map<string, Target>();
  for (const profile of profiles.parse(input)) {
    const { name, namespace, url, verification } = profile;
    const key = "/" + namespace + "/" + name;
    const origin = new URL(url);
    const internal =
      origin.hostname === name + "." + namespace + ".svc" &&
      origin.protocol === "http:" &&
      (!!origin.port || url.endsWith(":80"));
    if (
      targets.has(key) ||
      (origin.origin !== url && !(internal && origin.origin + ":80" === url)) ||
      (!internal && (origin.protocol !== "https:" || origin.port))
    )
      throw Error("Invalid or duplicate target");
    let held = false;
    for (const check of verification.checks) {
      if (
        "tcp" in check &&
        (!internal || check.tcp.port !== Number(origin.port || 80))
      )
        throw Error("TCP requires the declared service port");
      if (internal && ("browser" in check || "browserContinuity" in check))
        throw Error("Browser requires HTTPS");
      if ("browserContinuity" in check) {
        const c = check.browserContinuity;
        if (held || (c.require.preserveSession && !c.session))
          throw Error("Invalid continuity contract");
        held = true;
      }
    }
    targets.set(key, profile);
  }
  return targets;
}
