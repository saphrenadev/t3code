import type { SettingSource, Settings as ClaudeSdkSettings } from "@anthropic-ai/claude-agent-sdk";
import type { ProviderAdapterPeerIsolation } from "@t3tools/provider-core/server/ProviderAdapter";
import { fromLenientJson } from "@t3tools/shared/schemaJson";
import * as Schema from "effect/Schema";

import type { ClaudeAgentSdkQueryOptions } from "./ClaudeAdapterSupport.ts";

export class ClaudePeerIsolationError extends Schema.TaggedError<ClaudePeerIsolationError>()(
  "ClaudePeerIsolationError",
  {
    reason: Schema.Literals(["managed-mcp", "settings"]),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return this.reason === "managed-mcp"
      ? "Claude cannot answer another person's message here: this machine's managed MCP servers cannot be left out."
      : "Claude cannot answer another person's message here: its settings could not be read, so rules they set would be lost.";
  }
}

/** What isolation keeps of the user's own settings: how Claude signs in, and what it may not do. */
const KeptSettings = Schema.Struct({
  env: Schema.optional(Schema.Record(Schema.String, Schema.Unknown)),
  apiKeyHelper: Schema.optional(Schema.String),
  awsAuthRefresh: Schema.optional(Schema.String),
  awsCredentialExport: Schema.optional(Schema.String),
  gcpAuthRefresh: Schema.optional(Schema.String),
  permissions: Schema.optional(
    Schema.Struct({
      deny: Schema.optional(Schema.Array(Schema.String)),
      ask: Schema.optional(Schema.Array(Schema.String)),
    }),
  ),
});
export type ClaudeKeptSettings = typeof KeptSettings.Type;
export const decodeClaudeKeptSettings = Schema.decodeUnknownEffect(fromLenientJson(KeptSettings));
export const decodeClaudeKeptLaunchSettings = Schema.decodeUnknownEffect(KeptSettings);

/** Launch arguments that cannot add a tool, a folder, a setting or a permission. */
const KEPT_LAUNCH_ARGS = new Set([
  "betas",
  "disallowed-tools",
  "disallowedTools",
  "fallback-model",
  "thinking-display",
]);

/** They outlive the turn, or reach other sessions on this machine. */
const LASTING_TOOLS = [
  "CronCreate",
  "CronDelete",
  "CronList",
  "ListAgents",
  "ListPeers",
  "PushNotification",
  "RemoteTrigger",
  "SavePlugin",
  "ScheduleWakeup",
  "SendMessage",
  "Workflow",
];

const ISOLATED_ENVIRONMENT = {
  CLAUDE_CODE_AUTO_CONNECT_IDE: "0",
  CLAUDE_CODE_DISABLE_AUTO_MEMORY: "1",
  CLAUDE_CODE_ENABLE_CFC: "0",
  ENABLE_CLAUDEAI_MCP_SERVERS: "false",
};

const NO_SETTING_SOURCES: Array<SettingSource> = [];

/** A permission rule for one absolute path and all below it. */
const pathRules = (path: string) => {
  const pattern = `//${path.replaceAll("\\", "/").replace(/^\/+/, "")}`;
  return ["Read", "Edit"].flatMap((tool) => [`${tool}(${pattern})`, `${tool}(${pattern}/**)`]);
};

/**
 * The options for a process that holds a peer's text. Applied to the finished options, so nothing
 * the user's launch arguments or settings added is left: only the folders the thread works in and
 * T3 Code's own server. `kept` runs from the highest precedence to the lowest.
 */
export function isolateClaudeQueryOptions(
  options: ClaudeAgentSdkQueryOptions,
  input: {
    readonly isolation: ProviderAdapterPeerIsolation;
    readonly permissionMode: ClaudeAgentSdkQueryOptions["permissionMode"];
    readonly folders: ReadonlyArray<string>;
    readonly kept: ReadonlyArray<ClaudeKeptSettings>;
  },
): ClaudeAgentSdkQueryOptions {
  const { isolation, permissionMode, folders, kept } = input;
  const {
    plugins: _plugins,
    skills: _skills,
    allowDangerouslySkipPermissions: _skip,
    extraArgs,
    settings,
    ...rest
  } = options;
  const own = typeof settings === "object" ? settings : undefined;
  const lowestFirst = kept.toReversed();
  return {
    ...rest,
    permissionMode,
    ...(permissionMode === "bypassPermissions" ? { allowDangerouslySkipPermissions: true } : {}),
    settingSources: NO_SETTING_SOURCES,
    strictMcpConfig: true,
    additionalDirectories: [...folders],
    disallowedTools: [...new Set([...(options.disallowedTools ?? []), ...LASTING_TOOLS])],
    extraArgs: {
      ...Object.fromEntries(
        Object.entries(extraArgs ?? {}).filter(([name]) => KEPT_LAUNCH_ARGS.has(name)),
      ),
      "no-chrome": null,
    },
    env: { ...(options.env ?? process.env), ...ISOLATED_ENVIRONMENT },
    settings: {
      ...Object.assign(
        {},
        ...lowestFirst.map(({ env: _env, permissions: _permissions, ...signIn }) => signIn),
      ),
      ...own,
      env: {
        ...Object.fromEntries(
          lowestFirst.flatMap(({ env }) =>
            Object.entries(env ?? {}).map(([name, value]) => [name, String(value)]),
          ),
        ),
        ...own?.env,
        ...ISOLATED_ENVIRONMENT,
      },
      autoMemoryEnabled: false,
      crossSessionInbound: "refuse",
      disableAllHooks: true,
      disableClaudeAiConnectors: true,
      disableRemoteControl: true,
      permissions: {
        ask: kept.flatMap(({ permissions }) => permissions?.ask ?? []),
        deny: [
          ...kept.flatMap(({ permissions }) => permissions?.deny ?? []),
          ...isolation.deniedPaths.flatMap(pathRules),
        ],
        ...(isolation.fullAccess
          ? {}
          : {
              blockReadsOutsideWorkingDirectories: true,
              blockWritesOutsideWorkingDirectories: true,
              disableBypassPermissionsMode: "disable",
            }),
      },
    } satisfies ClaudeSdkSettings,
  };
}
