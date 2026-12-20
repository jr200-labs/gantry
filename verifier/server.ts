import { setTimeout as delay } from "node:timers/promises";
import { TLSSocket } from "node:tls";
import type { Target, State, Attempt } from "./types.js";
import { loadTargets } from "./profile.js";
export { loadTargets };
import { healthy } from "./probes.js";
import { browsers } from "./browser.js";
import type { SecureContextOptions } from "node:tls";
// Independent HTTPS gate. Each client certificate is restricted to a fixed target.
// The client never supplies a URL, command, browser script or credentials.
import { createServer } from "node:https";
import { readFileSync } from "node:fs";
import {
  authorized,
  inspectDeployment,
  validate,
  repairAllowed,
} from "./gate.js";
const read = (file: string) => readFileSync("/credentials/" + file);
const states = new Map<string, State>();
const busy = new Set<string>();
const limit = 20 * 60 * 1000;
async function close(state?: State) {
  await state?.session?.browser?.close().catch(() => {});
}
export async function check(
  target: Target,
  body: unknown,
  inspect = inspectDeployment,
) {
  const key = target.namespace + "/" + target.name;
  const prior = states.get(key);

  const decision = validate(body, prior);
  if (decision) return decision;
  const { step, revision, candidate } = body as Attempt;
  // Restore also has a mandatory 30s observation window.
  const signal = AbortSignal.timeout(
    parseInt(target.verification.timeout, 10) * 1000 +
      (step === "restore" ? 30000 : 0),
  );
  const inspectCurrent = (digest?: string) => inspect(target, digest, signal);
  if (step === "restore") {
    // A rollback hook comes from the previous chart, not the failed revision.
    // Revalidate its pinned image and observe continuous readiness for 30s.
    for (let i = 0; i <= 6; i++) {
      if (i) await delay(5000, undefined, { signal });
      await inspectCurrent(candidate);
      await healthy(target, signal, false);
    }
  } else if (step === "verify") await inspectCurrent(candidate);
  if (step === "arm") {
    const state: State = {
      revision,
      candidate,
      created: Date.now(),
      previous: await inspectCurrent(),
    };
    try {
      await healthy(target, signal);
    } catch (error) {
      signal.throwIfAborted();
      let grant;
      try {
        grant = JSON.parse(
          readFileSync("/repair/" + target.name + ".json", "utf8"),
        );
      } catch {
        throw error;
      }
      if (!repairAllowed(grant, { revision, step, candidate }, state.previous))
        throw error;
      state.repair = grant.approval;
      console.warn(
        JSON.stringify({
          target: key,
          revision,
          candidate,
          missingBaseline: true,
          approval: state.repair,
        }),
      );
    }
    if (!state.repair) await browsers(target, state, true, false, signal);
    await close(prior);
    states.set(key, state);
    return 204;
  }
  if (step !== "restore") await healthy(target, signal);
  if (prior?.done && step !== "restore") return 204;
  await browsers(
    target,
    prior,
    false,
    !prior?.previous?.endsWith("@" + candidate),
    signal,
  );
  signal.throwIfAborted();
  await inspectCurrent(candidate);
  signal.throwIfAborted();
  await close(prior);
  states.set(key, {
    revision: step === "restore" ? prior!.revision : revision,
    candidate,
    done: true,
    created: Date.now(),
  });
  return 204;
}
setInterval(() => {
  for (const [key, state] of states)
    if (!busy.has(key) && Date.now() - state.created > limit) {
      states.delete(key);
      void close(state);
    }
}, 30000).unref();
export const credentials = () => ({
  cert: read("tls.crt"),
  key: read("tls.key"),
  ca: read("ca.crt"),
});
export function createVerifier(
  credentials: () => SecureContextOptions,
  targets: Map<string, Target>,
  check: (target: Target, body: unknown) => Promise<number>,
) {
  const server = createServer(
    { ...credentials(), requestCert: true, rejectUnauthorized: true },
    async (req, res) => {
      const end = (code: number) => {
        res.writeHead(code);
        res.end();
      };
      const path = req.url ?? "";
      const target = targets.get(path);
      if (req.method !== "POST" || !target) return end(404);
      if (
        !(req.socket instanceof TLSSocket) ||
        !req.socket.authorized ||
        !authorized(path, req.socket.getPeerCertificate())
      )
        return end(403);
      if (busy.has(path)) return end(409);
      busy.add(path);
      try {
        let raw = "";
        for await (const part of req) {
          raw += part;
          if (raw.length > 1024) return end(413);
        }
        let body;
        try {
          body = JSON.parse(raw);
        } catch {
          return end(400);
        }
        const result = await check(target, body);
        console.info(
          JSON.stringify({
            target: target.name,
            revision: body?.revision,
            step: body?.step,
            result,
          }),
        );
        end(result);
      } catch (error) {
        const reason =
          error instanceof Error &&
          /^failed (tcp|http|json|websocket) check [0-9]+$/.test(error.message)
            ? error.message
            : "verification failed";
        console.error(JSON.stringify({ target: path, reason }));
        end(503);
      } finally {
        busy.delete(path);
      }
    },
  );
  server.requestTimeout = 10000;
  const timer = setInterval(() => {
    try {
      server.setSecureContext(credentials());
    } catch {
      console.error("certificate refresh failed");
    }
  }, 60000).unref();
  server.on("close", () => clearInterval(timer));
  return server;
}
export function configuredTargets(raw = process.env.DELIVERY_PROFILES) {
  if (!raw) throw Error("Missing DELIVERY_PROFILES");
  return loadTargets(JSON.parse(raw));
}
if (process.argv[1] === import.meta.filename)
  createVerifier(credentials, configuredTargets(), check).listen(8443);
