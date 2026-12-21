import { test } from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { loadTargets, resolveTarget, check } from "./dist/server.js";
import { healthy, assertJson } from "./dist/probes.js";
import { profiles } from "./dist/profile.js";

const configuredTargets = (raw) => loadTargets(JSON.parse(raw));
const demo = { namespace: "apps", name: "demo", url: "https://demo.example" };
const spec = {
  visible: { selector: "#ready" },
  session: { path: "/session", field: "user.active", equals: true },
  require: { preserveSession: true },
};
const parse = (checks, changes = {}) =>
  configuredTargets(
    JSON.stringify([{ ...demo, verification: { checks }, ...changes }]),
  ).get("/apps/demo");
test("startup validates all six kinds and defaults", () => {
  const target = parse([
    { http: { path: "/health" } },
    { json: spec.session },
    { websocket: { path: "/ws" } },
    { browser: specWithoutRequire() },
    { browserContinuity: spec },
  ]);
  assert.equal(target.verification.timeout, "90s");
  assert.equal(target.verification.checks[0].http.status, 200);
  assert.equal(
    target.verification.checks.at(-1).browserContinuity.require.preservePage,
    true,
  );
  assert.ok(
    parse([{ tcp: { port: 8080 } }], { url: "http://demo.apps.svc:8080" }),
  );
});
function specWithoutRequire() {
  return { visible: spec.visible, session: spec.session };
}
test("invalid, ambiguous and out-of-scope profiles fail closed", () => {
  for (const raw of [
    "null",
    "[]",
    "bad",
    "",
    JSON.stringify(
      Array(2).fill({
        ...demo,
        verification: { checks: [{ browser: specWithoutRequire() }] },
      }),
    ),
  ])
    assert.throws(() => configuredTargets(raw));
  for (const checks of [
    [],
    [{ other: {} }],
    [{ http: { path: "//other" } }],
    [{ http: { path: "/ok", status: 600 } }],
    [{ http: { path: "/ok" }, tcp: { port: 80 } }],
    [{ browserContinuity: spec }, { browserContinuity: spec }],
    [{ browserContinuity: { ...spec, session: undefined } }],
    [{ tcp: { port: 443 } }],
    [{ websocket: { path: "/\\other" } }],
    [{ browser: { visible: { selector: "" } } }],
  ])
    assert.throws(() => parse(checks));
  const checks = [{ http: { path: "/ok" } }];
  for (const change of [
    { rehearsal: {} },
    { url: "http://other.apps.svc:8080" },
    { url: "https://user@demo.example" },
    { verification: { checks, timeout: "121s" } },
  ])
    assert.throws(() => parse(checks, change));
  assert.throws(() =>
    parse([{ tcp: { port: 81 } }], { url: "http://demo.apps.svc:8080" }),
  );
});
test("JSON comparisons are typed and never inherit fields", () => {
  assertJson(spec.session, { user: { active: true } });
  for (const data of [
    { user: { active: "true" } },
    {},
    Object.create({ user: { active: true } }),
  ])
    assert.throws(() => assertJson(spec.session, data));
});
test("local TCP, HTTP, JSON and WebSocket probes observe a real service", async (t) => {
  let attempts = 0;
  const server = createServer((req, res) => {
    if (req.url === "/slow") return;
    if (req.url === "/retry" && ++attempts === 1) res.writeHead(503);
    if (req.url === "/redirect") res.writeHead(302, { location: "/ok" });
    res.end(JSON.stringify({ user: { active: true } }));
  });
  server.on("upgrade", (req, socket) => {
    const accept = createHash("sha1")
      .update(
        req.headers["sec-websocket-key"] +
          "258EAFA5-E914-47DA-95CA-C5AB0DC85B11",
      )
      .digest("base64");
    socket.write(
      "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " +
        accept +
        "\r\n\r\n",
    );
    socket.on("data", () => socket.end());
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => {
    server.closeAllConnections();
    server.close();
  });
  const port = server.address().port;
  const local = (checks) =>
    profiles.parse([
      { ...demo, url: "http://127.0.0.1:" + port, verification: { checks } },
    ])[0];
  const target = local([
    { tcp: { port } },
    { http: { path: "/retry" } },
    { json: spec.session },
    { websocket: { path: "/ws" } },
  ]);
  const candidate = "sha256:" + "a".repeat(64);
  for (const step of ["arm", "verify"])
    assert.equal(
      await check(
        target,
        { step, revision: 2, candidate },
        async () => "image@" + candidate,
      ),
      204,
    );
  assert.equal(attempts, 3);
  for (const probe of [
    { http: { path: "/redirect" } },
    { json: { ...spec.session, equals: false } },
    { http: { path: "/ok", status: 204 } },
  ])
    await assert.rejects(
      healthy(local([probe]), AbortSignal.timeout(1000), false),
    );
  await assert.rejects(
    healthy(local([{ http: { path: "/slow" } }]), AbortSignal.timeout(100)),
  );
});

test("policy lookup binds the hook to the exact app checks and infra endpoint", async () => {
  const spec = {
    verification: { checks: [{ http: { path: "/readyz" } }] },
    strategy: "single-writer",
  };
  const policy = createHash("sha256")
    .update(
      '{"strategy":"single-writer","verification":{"checks":[{"http":{"path":"/readyz"}}]}}',
    )
    .digest("hex");
  const read = async (namespace, name) => {
    assert.deepEqual([namespace, name], ["apps", "demo"]);
    return {
      spec,
      url: demo.url,
      pin:
        spec.verification.checks[0].http.path === "/readyz"
          ? policy
          : "b".repeat(64),
    };
  };
  const target = await resolveTarget(
    "/apps/demo",
    { policy, url: "https://other.example" },
    read,
  );
  assert.equal(target.url, demo.url);
  await assert.rejects(resolveTarget("/apps/demo", {}, read));
  spec.verification.checks[0].http.path = "/changed";
  await assert.rejects(resolveTarget("/apps/demo", { policy }, read));
});
