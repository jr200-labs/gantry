import { test } from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { profiles } from "./dist/profile.js";
import { browsers } from "./dist/browser.js";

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
