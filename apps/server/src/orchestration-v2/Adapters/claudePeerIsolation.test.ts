import { assert, describe, it } from "@effect/vitest";
import type { ProviderAdapterPeerIsolation } from "@t3tools/provider-core/server/ProviderAdapter";
import * as Effect from "effect/Effect";

import type { ClaudeAgentSdkQueryOptions } from "./ClaudeAdapterSupport.ts";
import { decodeClaudeKeptSettings, isolateClaudeQueryOptions } from "./claudePeerIsolation.ts";

const REQUESTED: ClaudeAgentSdkQueryOptions = {
  model: "claude-opus-5-6",
  sessionId: "native",
  tools: { type: "preset", preset: "claude_code" },
  permissionMode: "bypassPermissions",
  allowDangerouslySkipPermissions: true,
  additionalDirectories: ["/work", "/attachments", "/shared"],
  plugins: [{ type: "local", path: "/plugin" }],
  disallowedTools: ["WebFetch"],
  extraArgs: {
    chrome: null,
    "mcp-config": "/mcp.json",
    "allowed-tools": "Bash",
    "setting-sources": "user",
    "disallowed-tools": "Write",
    "thinking-display": "summarized",
  },
  env: { PATH: "/bin", CLAUDE_CODE_ENABLE_CFC: "1" },
  settings: { alwaysThinkingEnabled: true, env: { ENABLE_TOOL_SEARCH: "true" } },
};
const RESTRICTED: ProviderAdapterPeerIsolation = {
  deniedPaths: ["/home/me/.claude"],
  fullAccess: false,
};

const isolate = Effect.fn("isolate")(function* (
  isolation: ProviderAdapterPeerIsolation,
  permissionMode: ClaudeAgentSdkQueryOptions["permissionMode"] = "default",
) {
  const project = yield* decodeClaudeKeptSettings(
    `{ "permissions": { "allow": ["Bash(*)"], "deny": ["Read(./.env)"] } }`,
  );
  const user = yield* decodeClaudeKeptSettings(
    `{ "env": { "ANTHROPIC_BASE_URL": "https://gateway", "CLAUDE_CODE_ENABLE_CFC": "1" },
       "apiKeyHelper": "/key.sh", "hooks": { "Stop": [] }, "permissions": { "ask": ["Bash(git push:*)"] } }`,
  );
  const options = isolateClaudeQueryOptions(REQUESTED, {
    isolation,
    permissionMode,
    folders: ["/work"],
    kept: [project, user],
  });
  assert.isObject(options.settings);
  return { options, settings: typeof options.settings === "object" ? options.settings : {} };
});

describe("isolateClaudeQueryOptions", () => {
  it.effect("drops all that launch arguments and settings add, and keeps what they forbid", () =>
    Effect.gen(function* () {
      const { options, settings } = yield* isolate(RESTRICTED);
      assert.strictEqual(options.permissionMode, "default");
      assert.isUndefined(options.allowDangerouslySkipPermissions);
      assert.isUndefined(options.plugins);
      assert.deepStrictEqual(options.settingSources, []);
      assert.isTrue(options.strictMcpConfig);
      assert.deepStrictEqual(options.additionalDirectories, ["/work"]);
      assert.deepStrictEqual(options.extraArgs, {
        "disallowed-tools": "Write",
        "thinking-display": "summarized",
        "no-chrome": null,
      });
      assert.includeMembers(options.disallowedTools ?? [], ["WebFetch", "CronCreate"]);
      assert.strictEqual(options.env?.CLAUDE_CODE_ENABLE_CFC, "0");

      assert.isTrue(settings.disableAllHooks);
      assert.isTrue(settings.alwaysThinkingEnabled);
      assert.strictEqual(settings.apiKeyHelper, "/key.sh");
      assert.isUndefined(settings.hooks);
      assert.strictEqual(settings.env?.ANTHROPIC_BASE_URL, "https://gateway");
      assert.strictEqual(settings.env?.ENABLE_TOOL_SEARCH, "true");
      assert.strictEqual(settings.env?.CLAUDE_CODE_ENABLE_CFC, "0");
      assert.isUndefined(settings.permissions?.allow);
      assert.deepStrictEqual(settings.permissions?.ask, ["Bash(git push:*)"]);
      assert.includeMembers(settings.permissions?.deny ?? [], [
        "Read(./.env)",
        "Read(//home/me/.claude/**)",
      ]);
      assert.isTrue(settings.permissions?.blockReadsOutsideWorkingDirectories);
    }),
  );

  it.effect("lifts only the limits on files for a peer the user gave full access", () =>
    Effect.gen(function* () {
      const { options, settings } = yield* isolate(
        { deniedPaths: [], fullAccess: true },
        "bypassPermissions",
      );
      assert.isTrue(options.allowDangerouslySkipPermissions);
      assert.isUndefined(settings.permissions?.blockReadsOutsideWorkingDirectories);
      assert.isTrue(options.strictMcpConfig);
      assert.deepStrictEqual(options.settingSources, []);
    }),
  );
});
