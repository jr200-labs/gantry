import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { once } from "node:events";
import { request } from "node:https";
const { createVerifier } = await import("./dist/server.js");

test("only the release certificate may submit verification", async (t) => {
  const cwd = mkdtempSync(join(tmpdir(), "delivery-check-"));
  t.after(() => rmSync(cwd, { recursive: true, force: true }));
  const openssl = (...args) =>
    execFileSync("openssl", args, { cwd, stdio: "ignore" });
  const read = (f) => readFileSync(join(cwd, f));
  openssl(
    "req",
    "-new",
    "-x509",
    "-newkey",
    "rsa:2048",
    "-nodes",
    "-subj",
    "/CN=test",
    "-days",
    "1",
    "-keyout",
    "ca.key",
    "-out",
    "ca.crt",
  );
  function issue(name, dns) {
    openssl(
      "req",
      "-new",
      "-newkey",
      "rsa:2048",
      "-nodes",
      "-subj",
      "/CN=" + name,
      "-keyout",
      name + ".key",
      "-out",
      name + ".csr",
    );
    writeFileSync(join(cwd, "ext"), "subjectAltName=DNS:" + dns);
    openssl(
      "x509",
      "-req",
      "-in",
      name + ".csr",
      "-CA",
      "ca.crt",
      "-CAkey",
      "ca.key",
      "-CAcreateserial",
      "-extfile",
      "ext",
      "-days",
      "1",
      "-out",
      name + ".crt",
    );
    return {
      cert: read(name + ".crt"),
      key: read(name + ".key"),
      ca: read("ca.crt"),
    };
  }
  const serverCert = issue("server", "localhost");
  const client = issue("client", "sample-delivery-check.agents.svc");
  const server = createVerifier(
    () => serverCert,
    new Map([
      ["/agents/sample", { name: "sample" }],
      ["/apps/dashboard", { name: "dashboard" }],
    ]),
    async () => 204,
  );
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => server.close());
  function send(path, options) {
    return new Promise((resolve, reject) => {
      request(
        {
          host: "127.0.0.1",
          servername: "localhost",
          port: server.address().port,
          method: "POST",
          path,
          ...options,
          agent: false,
        },
        (r) => {
          r.resume();
          resolve(r.statusCode);
        },
      )
        .on("error", reject)
        .end("{}");
    });
  }
  assert.equal(await send("/agents/sample", client), 204);
  assert.equal(await send("/apps/dashboard", client), 403);
  await assert.rejects(send("/agents/sample", { ca: client.ca }));
});
