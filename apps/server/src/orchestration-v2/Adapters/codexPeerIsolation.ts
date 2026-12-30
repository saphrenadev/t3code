import type { ProviderAdapterPeerIsolation } from "@t3tools/provider-core/server/ProviderAdapter";
import { tokenizeCliArgs } from "@t3tools/shared/cliArgs";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

/** The permission profile an isolated thread is loaded with. */
const PROFILE = "t3-peer";

const FEATURES_OFF = [
  "apps",
  "browser_use",
  "codex_hooks",
  "computer_use",
  "connectors",
  "hooks",
  "in_app_browser",
  "memories",
  "plugins",
] as const;

// Codex can apply a launch argument's feature after the thread's own config.
const FEATURE_ARGUMENT = new RegExp(
  `^(?:--enable=|(?:--config=|-c=?)?["']?features\\.)?(?:${FEATURES_OFF.join("|")})(?:\\s*=.*)?$`,
);

export class CodexPeerIsolationError extends Schema.TaggedError<CodexPeerIsolationError>()(
  "CodexPeerIsolationError",
  {
    reason: Schema.Literals(["config", "launch-arguments", "mcp-server-name", "profile"]),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    const detail = {
      config: "its config could not be read, so its own MCP servers cannot be left out.",
      "launch-arguments": `its launch arguments turn on ${FEATURES_OFF.join(", ")}, which cannot be left out.`,
      "mcp-server-name":
        "an MCP server in its config has a dot in its name and cannot be left out.",
      profile: "it did not apply the limits on what it may read. Update Codex and try again.",
    }[this.reason];
    return `Codex cannot answer another person's message here: ${detail}`;
  }
}

/** Whether a load names a permission profile. Codex takes that or a sandbox, never both. */
export const usesCodexPeerProfile = (isolation: ProviderAdapterPeerIsolation | undefined) =>
  isolation !== undefined && !isolation.fullAccess;

/** Thread config that leaves out all the user's config adds, and hides `deniedPaths`. */
export const codexPeerIsolationConfig = (
  isolation: ProviderAdapterPeerIsolation,
  mcpServerNames: ReadonlyArray<string>,
): Readonly<Record<string, Schema.Json>> => ({
  ...Object.fromEntries(FEATURES_OFF.map((feature) => [`features.${feature}`, false])),
  ...Object.fromEntries(mcpServerNames.map((name) => [`mcp_servers.${name}.enabled`, false])),
  ...(isolation.fullAccess
    ? {}
    : {
        // A search runs without asking, and its words leave this machine.
        web_search: "disabled",
        default_permissions: PROFILE,
        [`permissions.${PROFILE}`]: {
          extends: ":read-only",
          filesystem: Object.fromEntries(isolation.deniedPaths.map((path) => [path, "deny"])),
        },
      }),
});

const decodeLoaded = Schema.decodeUnknownEffect(
  Schema.Struct({ activePermissionProfile: Schema.Struct({ id: Schema.Literal(PROFILE) }) }),
);

/** Refuses a load whose answer does not show the profile, as from a Codex that ignores it. */
export const requireCodexPeerProfile = (
  config: Readonly<Record<string, Schema.Json>>,
  response: unknown,
) =>
  config.default_permissions === PROFILE
    ? decodeLoaded(response).pipe(
        Effect.mapError((cause) => new CodexPeerIsolationError({ reason: "profile", cause })),
        Effect.asVoid,
      )
    : Effect.void;

/** Refuses an isolated load that cannot leave out all the user's config adds. */
export const requireCodexPeerIsolation = Effect.fn("requireCodexPeerIsolation")(function* (input: {
  readonly launchArgs: string;
  readonly configRead: boolean;
  readonly dottedMcpServers: boolean;
}) {
  if (!input.configRead) return yield* new CodexPeerIsolationError({ reason: "config" });
  if (input.dottedMcpServers) {
    return yield* new CodexPeerIsolationError({ reason: "mcp-server-name" });
  }
  if (tokenizeCliArgs(input.launchArgs).some((argument) => FEATURE_ARGUMENT.test(argument))) {
    return yield* new CodexPeerIsolationError({ reason: "launch-arguments" });
  }
});
