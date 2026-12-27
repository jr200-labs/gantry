import { test } from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { profiles } from "./dist/profile.js";
import { browsers } from "./dist/browser.js";

test("aborted continuity checks wait for the borrowed browser to close", async () => {
  const waiting = Promise.withResolvers();
  const interrupted = Promise.withResolvers();
  const cleanup = Promise.withResolvers();
  const controller = new AbortController();
  const target = {
    verification: {
      checks: [{ browserContinuity: { require: { freshSession: false } } }],
    },
  };
  const state = {
    session: {
      browser: {
        close() {
          interrupted.reject(Error("browser closed"));
          return cleanup.promise;
        },
      },
      connected: {
        waitFor() {
          waiting.resolve();
          return interrupted.promise;
        },
      },
    },
  };
  let finished = false;
  const result = assert
    .rejects(
      browsers(target, state, false, false, controller.signal),
      /browser closed/,
    )
    .then(() => {
      finished = true;
    });
  await waiting.promise;
  controller.abort();
  await new Promise(setImmediate);
  const finishedBeforeCleanup = finished;
  cleanup.resolve();
  await result;
  assert.equal(finishedBeforeCleanup, false);
});

test(
  "browser selectors, JSON sessions and reload detection use a real browser",
  { skip: !process.env.CHROMIUM_PATH && !process.env.PLAYWRIGHT_BROWSERS_PATH },
  async (t) => {
    const server = createServer((req, res) => {
      if (req.url === "/identity")
        return res.end(JSON.stringify({ account: { signedIn: true } }));
      res.setHeader("Content-Type", "text/html");
      res.end('<main id="ready">Hello</main>');
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    t.after(() => server.close());
    const visible = { selector: "#ready" };
    const session = {
      path: "/identity",
      field: "account.signedIn",
      equals: true,
    };
    const [target] = profiles.parse([
      {
        namespace: "test",
        name: "app",
        url: "http://127.0.0.1:" + server.address().port,
        verification: {
          checks: [
            { browser: { visible, session } },
            {
              browserContinuity: {
                visible,
                session,
                require: { preserveSession: true },
              },
            },
          ],
        },
      },
    ]);
    const state = {};
    t.after(async () => state.session?.browser.close());
    const signal = AbortSignal.timeout(20000);
    await browsers(target, state, true, false, signal);
    await browsers(target, state, false, true, signal);
    await state.session.page.reload();
    await assert.rejects(
      browsers(target, state, false, true, signal),
      /reload/,
    );
  },
);
