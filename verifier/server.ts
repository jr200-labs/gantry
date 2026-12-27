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
  matchesImage,
  readPolicy,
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
  shutdown?: AbortSignal,
) {
  shutdown?.throwIfAborted();
  const key = target.namespace + "/" + target.name;
  const prior = states.get(key);

  if (
    prior &&
    prior.identity !== target.identity &&
    (body as Partial<Attempt> | null)?.step !== "arm"
  )
    return 409;
  const decision = validate(body, prior, target.requireDigest);
  if (decision) return decision;
  const { step, revision, candidate } = body as Attempt;
  // Restore also has a mandatory 30s observation window.
  const timeout = AbortSignal.timeout(
    parseInt(target.verification.timeout, 10) * 1000 +
      (step === "restore" ? 30000 : 0),
  );
  const signal = shutdown ? AbortSignal.any([timeout, shutdown]) : timeout;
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
      identity: target.identity,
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
    if (signal.aborted) {
      await close(state);
      signal.throwIfAborted();
    }
    states.set(key, state);
    return 204;
  }
  if (step !== "restore") await healthy(target, signal);
  if (prior?.done && step !== "restore") return 204;
  await browsers(
    target,
    prior,
    false,
    !matchesImage(prior?.previous, candidate),
    signal,
  );
  signal.throwIfAborted();
  await inspectCurrent(candidate);
  signal.throwIfAborted();
  await close(prior);
  signal.throwIfAborted();
  states.set(key, {
    revision: step === "restore" ? prior!.revision : revision,
    candidate,
    identity: target.identity,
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
  targets:
    | Map<string, Target>
    | ((path: string, body: unknown) => Promise<Target | undefined>),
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
      if (
        req.method !== "POST" ||
        !/^\/[a-z][a-z0-9-]{0,39}\/[a-z][a-z0-9-]{0,39}$/.test(path) ||
        (targets instanceof Map && !targets.has(path))
      )
        return end(404);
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
        const target =
          targets instanceof Map
            ? targets.get(path)
            : await targets(path, body);
        if (!target) return end(404);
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
export function canonical(value: unknown): string {
  return JSON.stringify(value, (_, v) =>
    v && typeof v === "object" && !Array.isArray(v)
      ? Object.fromEntries(
          Object.keys(v)
            .sort()
            .map((k) => [k, v[k]]),
        )
      : v,
  );
}
export async function resolveTarget(
  path: string,
  body: unknown,
  read = readPolicy,
) {
  const [, namespace, name] = path.split("/");
  const { spec, url, pin } = await read(namespace, name);
  if (!["single-writer", "worker", "rolling"].includes(spec.strategy))
    throw Error("unsupported strategy");
  if (
    spec.fingerprints?.policy === false
      ? pin !== "disabled"
      : !/^[a-f0-9]{64}$/.test(pin)
  )
    throw Error("invalid policy status");
  const request = body as { policy?: string; step?: string } | null;
  // Restore is issued by the previous chart with its previous policy pin.
  if (request?.step !== "restore" && request?.policy !== pin)
    throw Error("policy mismatch");
  const target = loadTargets([
    { namespace, name, url, verification: spec.verification },
  ]).get(path);
  if (!target) throw Error("missing target");
  return {
    ...target,
    strategy: spec.strategy,
    requireDigest: spec.fingerprints?.image !== false,
    identity: canonical([pin, url, spec]),
  };
}
if (process.argv[1] === import.meta.filename) {
  const stopping = new AbortController();
  const active = new Set<Promise<number>>();
  const server = createVerifier(
    credentials,
    resolveTarget,
    async (target, body) => {
      const job = check(target, body, inspectDeployment, stopping.signal);
      active.add(job);
      try {
        return await job;
      } finally {
        active.delete(job);
      }
    },
  ).listen(8443);

  async function stop(exitCode: number) {
    if (stopping.signal.aborted) return;
    server.close();
    server.closeAllConnections();
    stopping.abort();
    await Promise.allSettled(active);
    await Promise.all([...states.values()].map(close));
    states.clear();
    process.exitCode = exitCode;
  }

  process.on("SIGTERM", () => void stop(0));
  process.on("SIGINT", () => void stop(130));
}
