import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import {
  codexPeerIsolationConfig,
  requireCodexPeerIsolation,
  requireCodexPeerProfile,
} from "./codexPeerIsolation.ts";

const restricted = codexPeerIsolationConfig(
  { deniedPaths: ["/home/me/.claude"], fullAccess: false },
  ["linear"],
);
const READY = { launchArgs: "", configRead: true, dottedMcpServers: false };

describe("codexPeerIsolation", () => {
  it("turns off what the user's config adds and hides the denied paths", () => {
    assert.strictEqual(restricted["features.hooks"], false);
    assert.strictEqual(restricted["mcp_servers.linear.enabled"], false);
    assert.strictEqual(restricted.web_search, "disabled");
    assert.strictEqual(restricted.default_permissions, "t3-peer");
    assert.deepStrictEqual(restricted["permissions.t3-peer"], {
      extends: ":read-only",
      filesystem: { "/home/me/.claude": "deny" },
    });
    const full = codexPeerIsolationConfig({ deniedPaths: [], fullAccess: true }, []);
    assert.strictEqual(full["features.hooks"], false);
    assert.notProperty(full, "default_permissions");
  });

  it.effect("refuses an answer that does not show the profile", () =>
    Effect.gen(function* () {
      yield* requireCodexPeerProfile(restricted, { activePermissionProfile: { id: "t3-peer" } });
      yield* requireCodexPeerProfile({}, {});
      const ignored = yield* requireCodexPeerProfile(restricted, {
        activePermissionProfile: null,
      }).pipe(Effect.flip);
      assert.strictEqual(ignored.reason, "profile");
    }),
  );

  it.effect.each([
    "--enable hooks",
    "--enable=plugins",
    "-c features.apps=true",
    "--config=features.connectors=true",
    `-c 'features.hooks = true'`,
  ])("refuses launch arguments that turn a feature on: %s", (launchArgs) =>
    Effect.gen(function* () {
      const error = yield* requireCodexPeerIsolation({ ...READY, launchArgs }).pipe(Effect.flip);
      assert.strictEqual(error.reason, "launch-arguments");
    }),
  );

  it.effect("runs with other launch arguments, and only with a config it could read", () =>
    Effect.gen(function* () {
      yield* requireCodexPeerIsolation({ ...READY, launchArgs: "--enable goals -c model=apps" });
      const unread = yield* requireCodexPeerIsolation({ ...READY, configRead: false }).pipe(
        Effect.flip,
      );
      assert.strictEqual(unread.reason, "config");
      const dotted = yield* requireCodexPeerIsolation({ ...READY, dottedMcpServers: true }).pipe(
        Effect.flip,
      );
      assert.strictEqual(dotted.reason, "mcp-server-name");
    }),
  );
});
