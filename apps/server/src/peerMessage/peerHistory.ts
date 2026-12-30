import { resolveProviderInstanceEnabled, type ServerSettings } from "@t3tools/contracts/settings";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import { piLaunchSessionDir, resolvePiSessionsDir } from "@t3tools/provider-pi/server/usage";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import type * as SqlClient from "effect/sql/SqlClient";
import { parse as parseToml } from "smol-toml";

import * as ServerConfig from "../config.ts";

export interface StoredPeerHistory {
  readonly piFiles: ReadonlyArray<string>;
  readonly acpInstances: ReadonlySet<string>;
  readonly installed: ReadonlySet<string>;
}

/**
 * Changing Pi's launch directory doesn't move existing transcripts. Only read path and
 * instance metadata, including old threads. Never ask a provider to start or refresh here.
 */
export const readStoredPeerHistory = Effect.fn("readStoredPeerHistory")(function* (
  sql: SqlClient.SqlClient,
  instances: ReadonlyArray<ProviderInstance>,
) {
  const rows = yield* sql<{
    readonly driver: string;
    readonly instanceId: string;
    readonly file: string | null;
  }>`SELECT DISTINCT driver, provider_instance_id AS instanceId,
      CASE WHEN driver = 'pi' THEN json_extract(payload_json, '$.nativeThreadRef.nativeId') END AS file
    FROM orchestration_v2_projection_provider_threads
    WHERE driver IN ('pi', 'acpRegistry')`;
  const installed = new Set<string>();
  for (const instance of instances) {
    if (instance.driverKind !== "acpRegistry" && instance.driverKind !== "muse") continue;
    if ((yield* instance.snapshot.getSnapshot).installed) installed.add(instance.instanceId);
  }
  return {
    piFiles: rows.flatMap((row) => (row.driver === "pi" && row.file ? [row.file] : [])),
    acpInstances: new Set(
      rows.filter((row) => row.driver === "acpRegistry").map((row) => row.instanceId),
    ),
    installed,
  } satisfies StoredPeerHistory;
});

class PeerHistoryError extends Schema.TaggedError<PeerHistoryError>()("PeerHistoryError", {
  provider: Schema.String,
}) {
  override get message() {
    return `Cannot locate private history for ${this.provider}. Check the provider's history locations before allowing a peer turn.`;
  }
}

const field = (config: unknown, key: string): unknown =>
  typeof config === "object" && config !== null ? Reflect.get(config, key) : undefined;
const text = (config: unknown, key: string) => {
  const value = field(config, key);
  return typeof value === "string" ? value.trim() : "";
};

const HISTORY_VARIABLES = [
  "ANTIGRAVITY_DATA_DIR",
  "CLAUDE_CONFIG_DIR",
  "CODEX_HOME",
  "CODEX_SQLITE_HOME",
  "COPILOT_HOME",
  "CURSOR_CONFIG_DIR",
  "CURSOR_DATA_DIR",
  "FX_HOME",
  "HOME",
  "OPENCODE_DATA_DIR",
  "OPENCODE_DB",
  "PI_CODING_AGENT_DIR",
  "PI_CODING_AGENT_SESSION_DIR",
  "USERPROFILE",
  "VIBE_HOME",
  "XDG_CONFIG_HOME",
  "XDG_DATA_HOME",
  "XDG_STATE_HOME",
];

const decodeMuseHomes = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      version: Schema.Literal(1),
      entries: Schema.Record(Schema.String, Schema.String),
    }),
  ),
);

/** Resolve history moved out of the standard dot folders. No session contents are read. */
export const peerHistory = Effect.fn("peerHistory")(function* (
  providers: ServerSettings["providerInstances"],
  roots: ReadonlyArray<string>,
  stored?: StoredPeerHistory,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const home = yield* HostProcess.HomeDirectory;
  const environment = yield* HostProcess.Environment;
  const server = yield* ServerConfig.ServerConfig;
  const windows = yield* HostProcess.isWindows;
  const unavailable = (provider: string) => new PeerHistoryError({ provider });
  const privatePaths = new Set<string>();
  const folders = new Set<string>();
  const codexHomes = new Set([path.join(home, ".codex")]);
  const sqlHomes = new Set<string>();
  const resolve = (value: string, base = home) => path.resolve(expandHomePath(value.trim(), base));
  const dataFile = (file: string) => {
    for (const suffix of ["", "-wal", "-shm", "-journal"]) privatePaths.add(file + suffix);
  };
  const optionalFile = Effect.fnUntraced(function* (file: string, provider: string) {
    const fail = () => unavailable(provider);
    return (yield* fs.exists(file).pipe(Effect.mapError(fail)))
      ? yield* fs.readFileString(file).pipe(Effect.mapError(fail))
      : undefined;
  });
  for (const file of stored?.piFiles ?? []) {
    if (path.isAbsolute(file)) privatePaths.add(path.normalize(file));
  }
  const unresolved = new Set(stored?.acpInstances);
  const entries = Object.entries(providers);
  const environments: Array<NodeJS.ProcessEnv> = [environment];
  for (const [id, instance] of entries) {
    const { config, driver } = instance;
    const overrides: NodeJS.ProcessEnv = {};
    for (const variable of instance.environment ?? []) {
      if (!HISTORY_VARIABLES.includes(variable.name)) continue;
      if (typeof variable.value !== "string" || variable.valueRedacted)
        return yield* unavailable(id);
      overrides[variable.name] = variable.value;
    }
    const env = Object.keys(overrides).length ? { ...environment, ...overrides } : environment;
    if (env !== environment) environments.push(env);
    const base = env[windows ? "USERPROFILE" : "HOME"] || home;
    const configured = text(config, "homePath");
    if (driver === "codex") {
      for (const value of [configured, text(config, "shadowHomePath")]) {
        if (value) codexHomes.add(resolve(value, base));
      }
    } else if (configured) {
      privatePaths.add(resolve(configured, base));
    }
    if (driver === "pi") {
      const dir = piLaunchSessionDir(text(config, "launchArgs"));
      if (dir) {
        const expanded = expandHomePath(dir, base);
        if (path.isAbsolute(expanded)) privatePaths.add(path.normalize(expanded));
        else for (const root of roots) privatePaths.add(path.resolve(root, expanded));
      }
    }
    if (driver === "acpRegistry") {
      const paths = field(config, "historyPaths");
      const command = expandHomePath(text(config, "commandPath"), base);
      if (
        resolveProviderInstanceEnabled(instance) &&
        (stored?.installed.has(id) ||
          (path.isAbsolute(command) &&
            (yield* fs.exists(command).pipe(Effect.mapError(() => unavailable(id))))))
      ) {
        unresolved.add(id);
      }
      if (Array.isArray(paths) && paths.length > 0) {
        for (const value of paths) {
          if (typeof value !== "string" || !path.isAbsolute(expandHomePath(value.trim(), base))) {
            return yield* unavailable(id);
          }
          const file = resolve(value, base);
          if (file === home || file === path.dirname(file)) return yield* unavailable(id);
          privatePaths.add(file);
          if (file.endsWith(".db") || file.endsWith(".sqlite") || file.endsWith(".sqlite3"))
            dataFile(file);
        }
        unresolved.delete(id);
      }
    }
  }
  const missing = unresolved.values().next();
  if (!missing.done) return yield* unavailable(missing.value);

  for (const env of environments) {
    const base = env[windows ? "USERPROFILE" : "HOME"] || home;
    if (base !== home) folders.add(path.resolve(base));
    for (const relative of [
      ".claude/projects",
      ".claude/history.jsonl",
      ".copilot",
      ".pi/agent/sessions",
      ".kiro",
      ".vibe/logs/session",
    ]) {
      privatePaths.add(path.resolve(base, relative));
    }
    for (const name of ["XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME"]) {
      const value = env[name]?.trim();
      if (value && resolve(value, base) !== home) folders.add(resolve(value, base));
    }
    for (const name of [
      "ANTIGRAVITY_DATA_DIR",
      "CLAUDE_CONFIG_DIR",
      "COPILOT_HOME",
      "CURSOR_CONFIG_DIR",
      "CURSOR_DATA_DIR",
      "FX_HOME",
      "VIBE_HOME",
      "PI_CODING_AGENT_DIR",
      "PI_CODING_AGENT_SESSION_DIR",
    ]) {
      const value = env[name]?.trim();
      if (value) privatePaths.add(resolve(value, base));
    }
    if (env.CODEX_HOME?.trim()) codexHomes.add(resolve(env.CODEX_HOME, base));
    if (env.CODEX_SQLITE_HOME?.trim()) sqlHomes.add(resolve(env.CODEX_SQLITE_HOME, base));
    privatePaths.add(yield* resolvePiSessionsDir(env, base));
    const data = env.XDG_DATA_HOME?.trim();
    const defaults = path.join(
      data && path.isAbsolute(data) ? data : path.join(base, ".local", "share"),
      "opencode",
    );
    const dirs = new Set([
      path.join(base, ".local", "share", "opencode"),
      defaults,
      ...(env.OPENCODE_DATA_DIR ?? "")
        .split(",")
        .map((dir) => dir.trim())
        .filter(Boolean),
    ]);
    const db = env.OPENCODE_DB?.trim();
    for (const dir of dirs) {
      const folder = resolve(dir, base);
      privatePaths.add(folder);
      if (db && db !== ":memory:") dataFile(path.resolve(folder, expandHomePath(db, base)));
    }
  }
  for (const dir of codexHomes) {
    for (const relative of [
      "sessions",
      "archived_sessions",
      "sqlite",
      "memories",
      "shell_snapshots",
      "logs",
      "log",
      "auth.json",
    ]) {
      privatePaths.add(path.join(dir, relative));
    }
    const config = yield* optionalFile(path.join(dir, "config.toml"), "codex");
    if (config !== undefined) {
      const parsed = yield* Effect.try({
        try: () => parseToml(config),
        catch: () => unavailable("codex"),
      });
      const sqlite = text(parsed, "sqlite_home");
      if (sqlite) sqlHomes.add(path.resolve(dir, expandHomePath(sqlite, home)));
    }
  }
  for (const dir of sqlHomes) if (!codexHomes.has(dir)) privatePaths.add(dir);
  const cache = yield* optionalFile(
    path.join(server.stateDir, "usage-muse-home-cache-v1.json"),
    "muse",
  );
  const museHomes =
    cache === undefined
      ? []
      : Object.values(
          (yield* decodeMuseHomes(cache).pipe(Effect.mapError(() => unavailable("muse")))).entries,
        );
  for (const value of museHomes) {
    if (!path.isAbsolute(value)) return yield* unavailable("muse");
    privatePaths.add(path.normalize(value));
  }
  if (
    museHomes.length === 0 &&
    entries.some(
      ([id, instance]) =>
        instance.driver === "muse" &&
        resolveProviderInstanceEnabled(instance) &&
        stored?.installed.has(id),
    )
  ) {
    return yield* unavailable("muse");
  }
  return { privatePaths, folders, codexHomes: [...codexHomes] };
});
