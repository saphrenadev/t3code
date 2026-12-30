// oxlint-disable effecttsgo/node-builtin-import -- Drives the standalone launcher against real files and a real server lock.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { SERVER_EXIT_CODE_STATE_DIR_OWNED } from "@t3tools/contracts/desktopBootstrap";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";

import { Launcher, readServiceState, writeServiceState } from "../serviceLauncher.ts";
import { encodeForkIdentity, FORK_IDENTITY_FILE } from "./forkIdentity.ts";
import {
  encodeHotfixState,
  exchangeDirectories,
  hotfixRuntimeName,
  hotfixStatePath,
  readHotfixState,
  type HotfixPhase,
} from "./serviceHotfix.ts";
import { SERVICE_LAUNCHER_PROTOCOL } from "./serviceProtocol.ts";

const version = "1.0.0";
const from = "a".repeat(64);
const to = "b".repeat(64);
const directory = hotfixRuntimeName(version, to);
const packages = NodePath.resolve(import.meta.dirname, "../..");

/** What a build does once it starts as a trial. */
type Trial = "comes up" | "exits" | "finds the home owned" | "answers for another update";

const childSource = (build: string, trial: Trial) => `
const context = JSON.parse(process.env.T3_SERVICE_LAUNCHER_CONTEXT);
const trial = ${JSON.stringify(trial)};
if (context.hotfixId === undefined) process.send("active:${build}");
else if (trial === "exits") process.exit(1);
else if (trial === "finds the home owned") process.exit(${SERVER_EXIT_CODE_STATE_DIR_OWNED});
else {
  process.on("message", (message) => {
    if (message.type === "committed") process.send("committed:${build}");
  });
  process.send({ type: "prepared", updateId: trial === "comes up" ? context.hotfixId : "other" });
}
setInterval(() => {}, 1_000);
`;

const setup = Effect.fn(function* (options: {
  readonly phase: HotfixPhase;
  readonly trial?: Trial;
  /** The builds at the live and the waiting place when the launcher starts. */
  readonly live?: string;
  readonly waiting?: string | null;
  readonly activeVersion?: string;
}) {
  const fs = yield* FileSystem.FileSystem;
  const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-service-hotfix-" });
  const versions = NodePath.join(root, "runtime", "versions");
  const install = (name: string, runtimeVersion: string, archive: string) => {
    const target = NodePath.join(versions, name);
    NodeFS.mkdirSync(target, { recursive: true });
    const build = archive === to ? "new" : "old";
    NodeFS.writeFileSync(
      NodePath.join(target, "t3"),
      `#!${process.execPath}\n${childSource(build, options.trial ?? "comes up")}`,
      { mode: 0o755 },
    );
    NodeFS.writeFileSync(NodePath.join(target, ".install-complete"), `${runtimeVersion}\n`);
    NodeFS.writeFileSync(
      NodePath.join(target, FORK_IDENTITY_FILE),
      encodeForkIdentity(runtimeVersion, archive),
    );
  };
  install(version, version, options.live ?? from);
  if (options.waiting !== null) install(directory, version, options.waiting ?? to);
  const activeVersion = options.activeVersion ?? version;
  if (activeVersion !== version) install(activeVersion, activeVersion, "c".repeat(64));
  NodeFS.mkdirSync(NodePath.join(root, "userdata"), { recursive: true });
  NodeFS.writeFileSync(
    hotfixStatePath(root),
    encodeHotfixState({ version, from, to, directory, phase: options.phase }),
  );
  const statePath = NodePath.join(root, "runtime", "service-state.json");
  yield* Effect.promise(() =>
    writeServiceState(statePath, { protocol: SERVICE_LAUNCHER_PROTOCOL, activeVersion }),
  );
  const heard: Array<string> = [];
  const idle = Promise.withResolvers<void>();
  const settled = Promise.withResolvers<void>();
  const launcher = new Launcher(root, yield* Effect.promise(() => readServiceState(statePath)), {
    stateDirOwnerPollMs: 10,
    exchangeDirectories: (left, right) => exchangeDirectories(left, right, packages),
    writeLog: (line) => {
      if (line.includes("owns this T3 home")) idle.resolve();
    },
    onChildSpawn: (child) => {
      child.on("message", (message) => {
        if (typeof message !== "string") return;
        heard.push(message);
        settled.resolve();
      });
    },
  });
  const start = Effect.gen(function* () {
    const running = yield* Effect.forkScoped(Effect.promise(() => launcher.run()));
    yield* Effect.addFinalizer(() =>
      Effect.promise(() => launcher.stop("SIGTERM")).pipe(Effect.andThen(Fiber.join(running))),
    );
  });
  return {
    root,
    heard,
    start,
    runFailure: Effect.flip(
      Effect.tryPromise({ try: () => launcher.run(), catch: (error) => String(error) }),
    ),
    settled: Effect.promise(() => settled.promise),
    idle: Effect.promise(() => idle.promise),
    liveArchive: () =>
      JSON.parse(NodeFS.readFileSync(NodePath.join(versions, version, FORK_IDENTITY_FILE), "utf8"))
        .archiveSha256 as string,
    runtimes: () => NodeFS.readdirSync(versions),
    state: Effect.promise(() => readHotfixState(root)),
    ownHome: () => {
      const other = new NodeSqlite.DatabaseSync(
        NodePath.join(root, "userdata", "server-owner.sqlite"),
      );
      other.exec("BEGIN EXCLUSIVE;");
      return other;
    },
  };
});

it.layer(NodeServices.layer)("a rebuild of the installed version", (it) => {
  it.effect.each([
    { name: "is waiting", phase: "staged" },
    { name: "was put in place just before a crash", phase: "staged", live: to, waiting: from },
    { name: "was on trial when the launcher stopped", phase: "swapped", live: to, waiting: from },
  ] as const)("takes over when it $name and comes up", (options) =>
    Effect.gen(function* () {
      const service = yield* setup(options);
      yield* service.start;
      yield* service.settled;
      assert.deepEqual(service.heard, ["committed:new"]);
      assert.equal(service.liveArchive(), to);
      assert.equal((yield* service.state)?.phase, "committed");
    }),
  );

  it.effect.each(["exits", "answers for another update"] as const)(
    "goes back to the build before it when it %s",
    (trial) =>
      Effect.gen(function* () {
        const service = yield* setup({ phase: "staged", trial });
        yield* service.start;
        yield* service.settled;
        assert.deepEqual(service.heard, ["active:old"]);
        assert.equal(service.liveArchive(), from);
        assert.equal((yield* service.state)?.phase, "rolled-back");
        assert.deepEqual(service.runtimes(), [version]);
      }),
  );

  it.effect.each([
    { name: "a crash while going back", phase: "swapped" },
    { name: "a missing waiting build", phase: "staged", waiting: null },
    { name: "an installed build it does not know", phase: "staged", live: "d".repeat(64) },
  ] as const)("keeps the installed build after $name", (options) =>
    Effect.gen(function* () {
      const service = yield* setup(options);
      const live = service.liveArchive();
      yield* service.start;
      yield* service.settled;
      assert.deepEqual(service.heard, ["active:old"]);
      assert.equal(service.liveArchive(), live);
      assert.equal((yield* service.state)?.phase, "rolled-back");
      assert.deepEqual(service.runtimes(), [version]);
    }),
  );

  it.effect("preserves a fresh retry staged for a previously rolled-back digest", () =>
    Effect.gen(function* () {
      const service = yield* setup({ phase: "rolled-back" });
      yield* service.start;
      yield* service.settled;
      assert.deepEqual(service.heard, ["active:old"]);
      assert.sameMembers(service.runtimes(), [version, directory]);
    }),
  );

  it.effect("refuses to boot an uncommitted candidate without its rollback build", () =>
    Effect.gen(function* () {
      const service = yield* setup({ phase: "swapped", live: to, waiting: null });
      const error = yield* service.runFailure;
      assert.include(String(error), "previous runtime");
      assert.deepEqual(service.heard, []);
      assert.equal((yield* service.state)?.phase, "swapped");
    }),
  );

  it.effect("is dropped once another version is selected", () =>
    Effect.gen(function* () {
      const service = yield* setup({ phase: "staged", activeVersion: "1.1.0" });
      yield* service.start;
      yield* service.settled;
      assert.equal(service.liveArchive(), from);
      assert.equal((yield* service.state)?.phase, "rolled-back");
      assert.sameMembers(service.runtimes(), [version, "1.1.0"]);
    }),
  );

  it.effect("waits for another server to leave the home before it is put in place", () =>
    Effect.gen(function* () {
      const service = yield* setup({ phase: "staged" });
      const other = service.ownHome();
      yield* service.start;
      yield* service.idle;
      assert.equal(service.liveArchive(), from);
      assert.equal((yield* service.state)?.phase, "staged");
      other.close();
      yield* service.settled;
      assert.deepEqual(service.heard, ["committed:new"]);
      assert.equal(service.liveArchive(), to);
    }),
  );

  it.effect.each([
    { name: "during its trial", phase: "staged", trial: "finds the home owned" },
    { name: "after a crash in its trial", phase: "swapped", live: to, waiting: from, own: true },
  ] as const)("makes way for another server that takes the home $name", (options) =>
    Effect.gen(function* () {
      const service = yield* setup(options);
      const other = "own" in options ? service.ownHome() : undefined;
      yield* service.start;
      yield* service.idle;
      assert.equal(service.liveArchive(), from);
      assert.equal((yield* service.state)?.phase, "rolled-back");
      other?.close();
      yield* service.settled;
      assert.deepEqual(service.heard, ["active:old"]);
    }),
  );
});
