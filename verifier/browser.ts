import type { Browser, BrowserContext, WebSocket } from "playwright-core";
import type { State, Target } from "./types.js";
import type { BrowserCheck, Continuity } from "./profile.js";
import { assertJson } from "./probes.js";
import { setTimeout as delay } from "node:timers/promises";

async function launch(signal: AbortSignal) {
  const { chromium } = await import("playwright-core");
  signal.throwIfAborted();
  const browser = await chromium.launch({
    executablePath: process.env.CHROMIUM_PATH,
    timeout: 25000,
    // The verifier owns SIGINT/SIGTERM and waits for browser cleanup.
    handleSIGINT: false,
    handleSIGTERM: false,
  });
  if (signal.aborted) {
    await browser.close();
    signal.throwIfAborted();
  }
  return browser;
}
async function session(
  context: BrowserContext,
  url: string,
  spec: BrowserCheck,
) {
  if (!spec.session) return;
  const response = await context.request.get(url + spec.session.path, {
    maxRedirects: 0,
    timeout: 8000,
  });
  try {
    if (response.status() !== spec.session.status)
      throw Error("session unavailable");
    assertJson(spec.session, await response.json());
  } finally {
    await response.dispose();
  }
}
type Held = NonNullable<State["session"]>;
async function replacement(
  live: Set<WebSocket>,
  original: Set<WebSocket>,
  signal: AbortSignal,
) {
  // A broker may run on another origin and change ports after a restart.
  const endpoint = (socket: WebSocket) => {
    const url = new URL(socket.url());
    return url.protocol + "//" + url.hostname + url.pathname;
  };
  const expected = new Set([...original].map(endpoint));
  while (
    ![...live].some(
      (socket) =>
        !original.has(socket) &&
        (!expected.size || expected.has(endpoint(socket))),
    )
  )
    await delay(100, undefined, { signal });
}
async function open(
  browser: Browser,
  target: Target,
  spec: BrowserCheck | Continuity,
  existing: boolean,
  signal: AbortSignal,
): Promise<Held> {
  const context = await browser.newContext();
  try {
    const page = await context.newPage();
    const live = new Set<WebSocket>();
    const opened = new Set<WebSocket>();
    page.on("websocket", (socket) => {
      opened.add(socket);
      socket.on("framereceived", () => live.add(socket));
      socket.on("close", () => {
        live.delete(socket);
        opened.delete(socket);
      });
    });
    const path =
      (await target.rehearsal?.signIn(context, existing)) ?? spec.path;
    const response = await page.goto(target.url + path, {
      waitUntil: "domcontentloaded",
      timeout: 25000,
    });
    if (!response?.ok() || new URL(page.url()).origin !== target.url)
      throw Error("browser navigation");
    const visible = spec.visible;
    const connected =
      "selector" in visible
        ? page.locator("css=" + visible.selector).first()
        : page
            .getByRole("button", {
              name: new RegExp(
                "^" +
                  visible.buttonPrefix.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"),
              ),
            })
            .first();
    await connected.waitFor({ state: "visible", timeout: 30000 });
    await session(context, target.url, spec);
    if (existing) {
      if ("require" in spec && spec.require.reconnect)
        await replacement(live, new Set(), signal);
      await target.rehearsal?.prepare(page);
    }
    return {
      browser,
      page,
      connected,
      live,
      original: new Set(opened),
      origin: await page.evaluate(() => performance.timeOrigin),
    };
  } catch (e) {
    await context.close().catch(() => {});
    throw e;
  }
}
async function resume(
  target: Target,
  held: Held,
  spec: Continuity,
  changed: boolean,
  signal: AbortSignal,
) {
  const { page, connected, live, original, origin } = held;
  await connected.waitFor({ state: "visible", timeout: 45000 });
  if (changed && spec.require.reconnect)
    await replacement(live, original, signal);
  if (new URL(page.url()).origin !== target.url) throw Error("browser origin");
  if (spec.require.preserveSession)
    await session(page.context(), target.url, spec);
  await target.rehearsal?.resume(page);
  if (
    spec.require.preservePage &&
    (await page.evaluate(() => performance.timeOrigin)) !== origin
  )
    throw Error("reload");
}
export async function browsers(
  target: Target,
  state: State | undefined,
  arm: boolean,
  changed: boolean,
  signal: AbortSignal,
) {
  const checks = target.verification.checks.filter(
    (c) => "browser" in c || "browserContinuity" in c,
  );
  if (!checks.length) return;
  const borrowed = state?.session?.browser;
  const browser = borrowed ?? (await launch(signal));
  let closing: Promise<void> | undefined;
  const close = () => (closing ??= browser.close());
  // Interrupt outstanding Playwright calls, then await this same close in finally.
  const abort = () => void close().catch(() => {});
  signal.addEventListener("abort", abort, { once: true });
  let retain = false;
  try {
    for (const check of checks) {
      signal.throwIfAborted();
      if ("browser" in check) {
        const fresh = await open(browser, target, check.browser, false, signal);
        await fresh.page.context().close();
        continue;
      }
      const spec = check.browserContinuity;
      if (arm) {
        state!.session = await open(browser, target, spec, true, signal);
        retain = true;
        continue;
      }
      if (state?.session) {
        await resume(target, state.session, spec, changed, signal);
        if (!spec.require.freshSession) continue;
      }
      const fresh = await open(browser, target, spec, false, signal);
      try {
        if (state?.repair && spec.require.reconnect) {
          await fresh.page.context().setOffline(true);
          await fresh.connected.waitFor({ state: "hidden", timeout: 15000 });
          await fresh.page.context().setOffline(false);
          await resume(target, fresh, spec, true, signal);
        }
      } finally {
        await fresh.page.context().close();
      }
    }
    signal.throwIfAborted();
  } catch (e) {
    retain = false;
    throw e;
  } finally {
    signal.removeEventListener("abort", abort);
    if (signal.aborted) await close().catch(() => {});
    else if (!borrowed && !retain) await close();
  }
}
