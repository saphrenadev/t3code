import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { ProviderThreadId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import {
  makeProviderThread,
  makeThread,
  providerThreadUpdatedEvent,
  threadCreatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import { makePersistenceLayers } from "../../testkit/PersistenceLayers.ts";
import * as ServerConfig from "../config.ts";
import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import { readStoredPeerHistory, type StoredPeerHistory } from "./peerHistory.ts";
import { peerPrivatePaths } from "./peerPrivatePaths.ts";

/** A home folder with these folders in it, and T3 Code's data in its `.t3`. */
const withHome = Effect.fn("withHome")(function* (folders: ReadonlyArray<string>) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const home = yield* fs.realPath(yield* fs.makeTempDirectoryScoped({ prefix: "t3-private-" }));
  yield* Effect.forEach(folders, (folder) =>
    fs.makeDirectory(path.join(home, folder), { recursive: true }),
  );
  const denied = Effect.fnUntraced(function* (
    cwd: string,
    options: {
      readonly environment?: Record<string, string>;
      readonly stored?: StoredPeerHistory;
      readonly instances?: Parameters<typeof peerPrivatePaths>[0];
    } = {},
  ) {
    const paths = yield* peerPrivatePaths(
      options.instances ?? {},
      [path.join(home, cwd)],
      options.stored,
    ).pipe(
      Effect.provide(ServerConfig.layerTest(home, path.join(home, ".t3"))),
      Effect.provideService(HostProcess.HomeDirectory, home),
      Effect.provideService(HostProcess.Environment, options.environment ?? {}),
    );
    return (folder: string) =>
      paths.some((entry) => {
        const relative = path.relative(entry, path.join(home, folder));
        return !relative.startsWith("..") && !path.isAbsolute(relative);
      });
  });
  return { home, denied };
});

const layer = Layer.mergeAll(NodeServices.layer);

describe("peerPrivatePaths", () => {
  it.effect("hides every agent's history and login, and leaves toolchains and projects", () =>
    Effect.gen(function* () {
      const { denied } = yield* withHome([
        ".agent-nobody-listed/sessions",
        ".cargo/registry",
        ".claude/projects",
        ".codex/packages",
        ".codex/sessions",
        ".config/gh",
        ".config/git",
        ".local/share/opencode",
        ".local/share/pnpm",
        ".rustup",
        ".ssh",
        ".t3/backups",
        ".t3/userdata",
        ".t3/worktrees/app",
        "projects/app",
      ]);
      const isDenied = yield* denied("projects/app");
      for (const folder of [
        ".agent-nobody-listed/sessions",
        ".claude/projects/x.jsonl",
        ".codex/sessions",
        ".config/gh",
        ".local/share/opencode",
        ".ssh/id_ed25519",
        ".t3/backups",
        ".t3/userdata/statev2.sqlite",
        "Library/Application Support/Cursor",
      ]) {
        assert.isTrue(isDenied(folder), folder);
      }
      for (const folder of [
        ".cargo/registry",
        ".codex/packages",
        ".config/git",
        ".local/share/pnpm",
        ".rustup",
        ".t3/worktrees/app",
        "projects/app",
      ]) {
        assert.isFalse(isDenied(folder), folder);
      }
    }).pipe(Effect.scoped, Effect.provide(layer)),
  );

  it.effect(
    "keeps a thread's own folder readable inside a private one, and nothing beside it",
    () =>
      Effect.gen(function* () {
        const { denied } = yield* withHome([
          ".notes/mine/src",
          ".notes/other",
          ".t3/userdata/work",
        ]);
        const isDenied = yield* denied(".notes/mine");
        assert.isFalse(isDenied(".notes/mine/src"));
        assert.isTrue(isDenied(".notes/other"));
        const inData = yield* denied(".t3/userdata/work");
        assert.isTrue(inData(".t3/userdata/work"));
      }).pipe(Effect.scoped, Effect.provide(layer)),
  );

  it.effect("follows homes moved by settings and variables", () =>
    Effect.gen(function* () {
      const { home, denied } = yield* withHome([
        "elsewhere/claude",
        "elsewhere/codex/packages",
        "elsewhere/codex/sessions",
        "elsewhere/pi",
        "snapshots",
        "projects/app",
      ]);
      const isDenied = yield* denied("projects/app", {
        environment: { T3CODE_PEER_PRIVATE_PATHS: `${home}/snapshots`, XDG_CONFIG_HOME: home },
        instances: {
          [ProviderInstanceId.make("claude2")]: {
            driver: ProviderDriverKind.make("claudeAgent"),
            config: { homePath: "~/elsewhere/claude" },
          },
          [ProviderInstanceId.make("codex2")]: {
            driver: ProviderDriverKind.make("codex"),
            config: { shadowHomePath: `${home}/elsewhere/codex` },
          },
          [ProviderInstanceId.make("pi")]: {
            driver: ProviderDriverKind.make("pi"),
            environment: [
              { name: "PI_CODING_AGENT_DIR", value: `${home}/elsewhere/pi`, sensitive: false },
            ],
          },
        },
      });
      assert.isTrue(isDenied("elsewhere/claude"));
      assert.isTrue(isDenied("elsewhere/codex/sessions"));
      assert.isFalse(isDenied("elsewhere/codex/packages"));
      assert.isTrue(isDenied("elsewhere/pi"));
      assert.isTrue(isDenied("snapshots"));
      assert.isFalse(isDenied("projects/app"));
    }).pipe(Effect.scoped, Effect.provide(layer)),
  );

  it.effect(
    "keeps the original Pi transcript private after changing directories and closing its thread",
    () =>
      Effect.gen(function* () {
        const { home, denied } = yield* withHome([
          "projects/app/old",
          "elsewhere/current",
          "projects/app/.sessions",
        ]);
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const file = path.join(home, "projects/app/old/prior.jsonl");
        yield* fs.writeFileString(file, "PRIVATE_HISTORY");
        const sink = yield* EventSinkV2;
        const threadId = ThreadId.make("inactive");
        const now = yield* DateTime.now;
        const session = (kind: string, name: string, nativeId: string) => {
          const driver = ProviderDriverKind.make(kind);
          return providerThreadUpdatedEvent(
            "session-" + name,
            makeProviderThread(threadId, ProviderThreadId.make(name), now, {
              driver,
              providerInstanceId: ProviderInstanceId.make(name),
              nativeThreadRef: { driver, nativeId, strength: "strong" },
            }),
          );
        };
        yield* sink.write({
          events: [
            threadCreatedEvent("create", makeThread(threadId, now, { archivedAt: now })),
            session("pi", "pi", file),
            session("acpRegistry", "local", "session-only"),
            session("codex", "codex", "unrelated"),
          ],
        });
        const stored = yield* readStoredPeerHistory(yield* SqlClient.SqlClient, []);
        assert.deepEqual(stored.piFiles, [file]);
        assert.deepEqual([...stored.acpInstances], ["local"]);
        const isDenied = yield* denied("projects/app", {
          stored,
          instances: {
            [ProviderInstanceId.make("pi")]: {
              driver: ProviderDriverKind.make("pi"),
              config: { launchArgs: "--session-dir .sessions" },
              environment: [
                {
                  name: "PI_CODING_AGENT_SESSION_DIR",
                  value: home + "/elsewhere/current",
                  sensitive: false,
                },
              ],
            },
            [ProviderInstanceId.make("local")]: {
              driver: ProviderDriverKind.make("acpRegistry"),
              enabled: false,
              config: { historyPaths: ["~/elsewhere/acp"] },
            },
          },
        });
        for (const name of [
          "projects/app/old/prior.jsonl",
          "projects/app/.sessions/new.jsonl",
          "elsewhere/current",
          "elsewhere/acp",
        ]) {
          assert.isTrue(isDenied(name), name);
        }
        assert.isFalse(isDenied("projects/app/old/source.ts"));
      }).pipe(
        Effect.scoped,
        Effect.provide(Layer.mergeAll(makePersistenceLayers().layerAll, layer)),
      ),
  );

  it.effect(
    "covers relocated OpenCode databases and their SQLite sidecars, plus Codex TOML and shadow homes",
    () =>
      Effect.gen(function* () {
        const { home, denied } = yield* withHome([
          "alternate/config",
          "alternate/shadow/packages",
          "alternate/shadow/sessions",
          "projects/app/old-data",
          "projects/app/agent",
          "projects/app/other",
          "projects/app/backup",
          ".t3/runtime/db-backup",
          ".t3/backups",
          ".t3/userdata/attachments",
        ]);
        const fs = yield* FileSystem.FileSystem;
        yield* fs.writeFileString(
          home + "/alternate/config/config.toml",
          'sqlite_home = "' + home + '/projects/app/old-data"',
        );
        const isDenied = yield* denied("projects/app", {
          environment: {
            OPENCODE_DATA_DIR: home + "/projects/app/agent," + home + "/projects/app/other",
            XDG_DATA_HOME: home + "/elsewhere",
            OPENCODE_DB: "../../projects/app/backup/db",
            CODEX_SQLITE_HOME: home + "/separate",
          },
          instances: {
            [ProviderInstanceId.make("codex")]: {
              driver: ProviderDriverKind.make("codex"),
              config: { homePath: "~/alternate/config", shadowHomePath: "~/alternate/shadow" },
            },
            [ProviderInstanceId.make("oc")]: {
              driver: ProviderDriverKind.make("opencode"),
              environment: [
                { name: "OPENCODE_DB", value: home + "/projects/app/local.db", sensitive: false },
              ],
            },
          },
        });
        for (const db of ["projects/app/backup/db", "projects/app/local.db"]) {
          for (const suffix of ["", "-wal", "-shm", "-journal"])
            assert.isTrue(isDenied(db + suffix), db + suffix);
        }
        for (const folder of [
          "alternate/shadow/sessions",
          "separate",
          "projects/app/old-data",
          "projects/app/agent",
          "projects/app/other",
          ".local/share/opencode",
          ".t3/runtime/db-backup/.retained",
          ".t3/backups",
          ".t3/userdata/attachments",
        ]) {
          assert.isTrue(isDenied(folder), folder);
        }
        assert.isFalse(isDenied("projects/app/backup/src.ts"));
        assert.isFalse(isDenied("alternate/shadow/packages"));
      }).pipe(Effect.scoped, Effect.provide(layer)),
  );

  it.effect("requires explicit ACP history for installed or previously used providers only", () =>
    Effect.gen(function* () {
      const { denied } = yield* withHome(["projects/app", "moved/transcripts"]);
      const id = ProviderInstanceId.make("custom");
      const driver = ProviderDriverKind.make("acpRegistry");
      const stored = {
        piFiles: [],
        installed: new Set<string>([id]),
        acpInstances: new Set<string>(),
      };
      const unused = {
        [ProviderInstanceId.make("unused")]: { driver: ProviderDriverKind.make("muse") },
      };
      const deniedFor = (historyPaths?: ReadonlyArray<string>, enabled = true) =>
        denied("projects/app", {
          stored,
          instances: { ...unused, [id]: { driver, enabled, config: { historyPaths } } },
        });
      for (const paths of [undefined, [], ["relative"], ["/"]]) {
        const error = yield* Effect.flip(deniedFor(paths));
        assert.equal(error._tag, "PeerHistoryError");
      }
      const checked = yield* deniedFor(["~/moved/transcripts"]);
      assert.isTrue(checked("moved/transcripts/log"));
      stored.installed.clear();
      assert.isFalse((yield* deniedFor())("projects/app/src"));
      stored.acpInstances.add(id);
      assert.equal((yield* Effect.flip(deniedFor(undefined, false)))._tag, "PeerHistoryError");
      assert.equal(
        (yield* Effect.flip(denied("projects/app", { stored })))._tag,
        "PeerHistoryError",
      );
    }).pipe(Effect.scoped, Effect.provide(layer)),
  );

  it.effect(
    "protects declared backups even as workspace roots and checks installed local ACP commands",
    () =>
      Effect.gen(function* () {
        const { home, denied } = yield* withHome([
          "snapshots",
          "agent/bin",
          ".t3/runtime/db-backup",
          "projects/test",
        ]);
        const fs = yield* FileSystem.FileSystem;
        const command = home + "/agent/bin/acp";
        yield* fs.writeFileString(command, "");
        const instances = {
          [ProviderInstanceId.make("local")]: {
            driver: ProviderDriverKind.make("acpRegistry"),
            config: { source: "local", commandPath: command },
          },
        };
        assert.equal(
          (yield* Effect.flip(denied("projects/test", { instances })))._tag,
          "PeerHistoryError",
        );
        const blocked = yield* denied("snapshots", {
          environment: { T3CODE_PEER_PRIVATE_PATHS: home + "/snapshots" },
        });
        assert.isTrue(blocked("snapshots/db"));
        assert.isTrue(
          (yield* denied(".t3/runtime/db-backup"))(".t3/runtime/db-backup/.retained/state.sqlite"),
        );
        assert.isTrue((yield* denied(".codex/sessions"))(".codex/sessions/project/log.jsonl"));
      }).pipe(Effect.scoped, Effect.provide(layer)),
  );

  it.effect(
    "uses known Muse homes without launching a provider and refuses malformed Codex storage settings",
    () =>
      Effect.gen(function* () {
        const { home, denied } = yield* withHome([
          ".codex",
          ".t3/userdata",
          "projects/test",
          "remote/muse",
        ]);
        const fs = yield* FileSystem.FileSystem;
        const installed = new Set(["muse"]);
        const stored = { installed, acpInstances: new Set<string>(), piFiles: [] };
        const instances = {
          [ProviderInstanceId.make("muse")]: {
            driver: ProviderDriverKind.make("muse"),
            enabled: true,
          },
        };
        const options = { instances, stored };
        assert.equal(
          (yield* Effect.flip(denied("projects/test", options)))._tag,
          "PeerHistoryError",
        );
        yield* fs.writeFileString(
          home + "/.t3/userdata/usage-muse-home-cache-v1.json",
          JSON.stringify({
            version: 1,
            entries: { executable: home + "/remote/muse" },
          }),
        );
        assert.isTrue((yield* denied("projects/test", options))("remote/muse/log"));
        yield* fs.writeFileString(home + "/.codex/config.toml", "sqlite_home = [");
        assert.equal(
          (yield* Effect.flip(denied("projects/test", options)))._tag,
          "PeerHistoryError",
        );
      }).pipe(Effect.scoped, Effect.provide(layer)),
  );
});
