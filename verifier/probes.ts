import { createConnection } from "node:net";
import { setTimeout as delay } from "node:timers/promises";
import type { JsonCheck } from "./profile.js";
import type { Target } from "./types.js";
export function assertJson(check: JsonCheck, data: unknown) {
  for (const key of check.field.split(".")) {
    if (!data || typeof data !== "object" || !Object.hasOwn(data, key))
      throw Error("missing field");
    data = Reflect.get(data, key);
  }
  if (data !== check.equals) throw Error("unexpected value");
}
function connect(url: URL, port: number, signal: AbortSignal) {
  return new Promise<void>((resolve, reject) => {
    const socket = createConnection({ host: url.hostname, port, signal });
    socket.once("error", reject);
    socket.once("connect", () => {
      socket.destroy();
      resolve();
    });
  });
}
function handshake(url: URL, signal: AbortSignal) {
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  return new Promise<void>((resolve, reject) => {
    const socket = new WebSocket(url);
    const abort = () => {
      socket.close();
      reject(signal.reason);
    };
    signal.addEventListener("abort", abort, { once: true });
    socket.onopen = () => {
      signal.removeEventListener("abort", abort);
      socket.close();
      resolve();
    };
    socket.onerror = socket.onclose = () => {
      signal.removeEventListener("abort", abort);
      reject(Error("websocket unavailable"));
    };
  });
}
export async function healthy(
  target: Target,
  signal: AbortSignal,
  retry = true,
) {
  for (const [index, check] of target.verification.checks.entries()) {
    if ("browser" in check || "browserContinuity" in check) continue;
    for (let attempt = 0; ; attempt++) {
      signal.throwIfAborted();
      const current = AbortSignal.any([signal, AbortSignal.timeout(8000)]);
      try {
        if ("tcp" in check)
          await connect(new URL(target.url), check.tcp.port, current);
        else if ("websocket" in check)
          await handshake(new URL(check.websocket.path, target.url), current);
        else {
          const spec = "json" in check ? check.json : check.http;
          const response = await fetch(target.url + spec.path, {
            signal: current,
            redirect: "error",
          });
          try {
            if (response.status !== spec.status)
              throw Error("unexpected status");
            if ("json" in check) assertJson(check.json, await response.json());
          } finally {
            if (!response.bodyUsed) await response.body?.cancel();
          }
        }
        break;
      } catch {
        if (!retry || attempt >= 2 || signal.aborted)
          throw Error("failed " + Object.keys(check)[0] + " check " + index);
        await delay(250 * (attempt + 1), undefined, { signal });
      }
    }
  }
}
