import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import * as TestConsole from "effect/testing/TestConsole";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import packageJson from "../../package.json" with { type: "json" };
import { makeReleaseSigner, withReleaseSignature } from "../../testkit/releaseSigning.ts";
import * as BootService from "../cloud/bootService.ts";
import { encodeForkIdentity, FORK_IDENTITY_FILE } from "../cloud/forkIdentity.ts";
import { pinnedRuntimePaths } from "../cloud/pinnedRuntime.ts";
import { ReleaseSigningKeys } from "../cloud/releaseSignature.ts";
import {
  encodeHotfixState,
  hotfixRuntimeName,
  hotfixStatePath,
  readHotfixState,
  type HotfixPhase,
} from "../cloud/serviceHotfix.ts";
import { SERVICE_LAUNCHER_PROTOCOL } from "../cloud/serviceProtocol.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as ProcessRunner from "../processRunner.ts";
import {
  publishServiceLauncher,
  serviceLauncherDir,
  writeServiceState,
} from "../serviceLauncher.ts";
import { runUpdate } from "./update.ts";

const version = packageJson.version;
const archive = new TextEncoder().encode("rebuilt archive");
const installed = "0".repeat(64);

/** Runs `t3 update` on a machine whose installed build of this version may trail the published one. */
const update = Effect.fn(function* (options: {
  readonly installed?: "current" | "older";
  /** Undefined without a service, else where the restarted launcher leaves the rebuild. */
  readonly service?: HotfixPhase;
  readonly assumeYes?: boolean;
  readonly before?: HotfixPhase;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const signer = yield* makeReleaseSigner;
  const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-update-hotfix-" });
  const digest = yield* Effect.promise(() => crypto.subtle.digest("SHA-256", archive));
  const published = Array.from(new Uint8Array(digest), (byte) =>
    byte.toString(16).padStart(2, "0"),
  ).join("");
  const runtime = pinnedRuntimePaths(path, baseDir, version, "linux");
  const identityPath = path.join(runtime.versionDir, FORK_IDENTITY_FILE);
  yield* fs.makeDirectory(runtime.versionDir, { recursive: true });
  yield* fs.writeFileString(runtime.entryPath, "");
  yield* fs.writeFileString(runtime.sentinelPath, `${version}\n`);
  yield* fs.writeFileString(
    identityPath,
    encodeForkIdentity(version, options.installed === "current" ? published : installed),
  );
  if (options.service !== undefined) {
    yield* Effect.promise(() =>
      publishServiceLauncher(serviceLauncherDir(baseDir), runtime.entryPath, version),
    );
    yield* Effect.promise(() =>
      writeServiceState(path.join(baseDir, "runtime", "service-state.json"), {
        protocol: SERVICE_LAUNCHER_PROTOCOL,
        activeVersion: version,
      }),
    );
  }
  const hotfix = {
    version,
    from: installed,
    to: published,
    directory: hotfixRuntimeName(version, published),
  };
  if (options.before !== undefined) {
    yield* fs.writeFileString(
      hotfixStatePath(baseDir),
      encodeHotfixState({ ...hotfix, phase: options.before }),
    );
  }
  const result = (stdout: string) => ({
    stdout,
    stderr: "",
    code: ChildProcessSpawner.ExitCode(0),
    timedOut: false,
    stdoutTruncated: false,
    stderrTruncated: false,
    stdoutInvalidUtf8: false,
    stderrInvalidUtf8: false,
  });
  const runner = ProcessRunner.ProcessRunner.of({
    run: ({ command, args }) =>
      Effect.gen(function* () {
        if (args.includes("--version")) return result(`t3 v${version}\n`);
        if (args.includes("__service-preflight")) {
          return result(
            JSON.stringify({
              status: "ready",
              version,
              launcherProtocol: SERVICE_LAUNCHER_PROTOCOL,
            }),
          );
        }
        const staging = args[args.indexOf("-C") + 1] ?? "";
        assert.equal(command, "tar");
        yield* fs.writeFileString(path.join(staging, "t3"), "rebuilt");
        // The exchange loads koffi from the new build's own packages.
        yield* fs.symlink(
          path.resolve(import.meta.dirname, "../../node_modules"),
          path.join(staging, "node_modules"),
        );
        return result("");
      }).pipe(Effect.orDie),
  });
  const restarts = yield* Ref.make(0);
  const plan = {
    program: [runtime.entryPath, "__service-launcher"] as const,
    baseDir,
    logPath: path.join(baseDir, "service.log"),
    unitPath: path.join(baseDir, "t3code.service"),
  };
  const service = BootService.BootService.of({
    status: Effect.succeed({
      supported: true,
      installed: options.service !== undefined,
      current: options.service !== undefined,
      ...(options.service === undefined
        ? {}
        : { installedVersion: version, installedBaseDir: baseDir }),
      problems: [],
      unitPath: plan.unitPath,
      logPath: plan.logPath,
    }),
    install: () => Effect.succeed(plan),
    uninstall: Effect.succeed(true),
    withStopped: (operation) => operation,
    restart: Effect.gen(function* () {
      yield* Ref.update(restarts, (count) => count + 1);
      const phase = options.service ?? "staged";
      yield* fs
        .writeFileString(
          hotfixStatePath(baseDir),
          encodeHotfixState({ ...hotfix, phase, reason: "candidate-exited:1" }),
        )
        .pipe(Effect.orDie);
      return "restarted" as const;
    }),
  });
  const checksums = `${published}  t3-${version}-linux-x64.tar.gz\n`;
  const { exit, output } = yield* Effect.gen(function* () {
    const exit = yield* Effect.exit(
      runUpdate({
        baseDir,
        logsDir: baseDir,
        databasePath: path.join(baseDir, "userdata", "statev2.sqlite"),
        serverRuntimeStatePath: path.join(baseDir, "server-runtime.json"),
        channel: undefined,
        requestedVersion: version,
        allowDowngrade: false,
        assumeYes: options.assumeYes ?? true,
      }),
    );
    return { exit, output: (yield* TestConsole.logLines).join("\n") };
  }).pipe(
    Effect.provide(
      Layer.mergeAll(
        Layer.succeed(BootService.BootService, service),
        Layer.succeed(ProcessRunner.ProcessRunner, runner),
        ManagedPolicy.layerTest(),
        Layer.succeed(
          HttpClient.HttpClient,
          withReleaseSignature(
            HttpClient.make((request) =>
              Effect.succeed(
                HttpClientResponse.fromWeb(
                  request,
                  new Response(request.url.endsWith("/SHA256SUMS") ? checksums : archive),
                ),
              ),
            ),
            checksums,
            signer,
          ),
        ),
        Layer.fresh(TestConsole.layer),
      ),
    ),
    Effect.provideService(ReleaseSigningKeys, [signer.key]),
    Effect.provideService(HostProcess.Platform, "linux"),
    Effect.provideService(HostProcess.Architecture, "x64"),
    Effect.provideService(HostProcess.Environment, { PATH: "" }),
  );
  return {
    failure: Option.getOrUndefined(Exit.findErrorOption(exit))?.message,
    succeeded: Exit.isSuccess(exit),
    output,
    restarts: yield* Ref.get(restarts),
    live: yield* fs.readFileString(runtime.entryPath),
    entries: yield* fs.readDirectory(path.dirname(runtime.versionDir)),
    hotfix,
    state: yield* Effect.promise(() => readHotfixState(baseDir)),
  };
});

it.layer(NodeServices.layer)("t3 update to a rebuild of the installed version", (it) => {
  it.effect("changes nothing when the published build is installed", () =>
    Effect.gen(function* () {
      const result = yield* update({ installed: "current", service: "committed" });
      assert.isTrue(result.succeeded, result.failure);
      assert.include(result.output, "already on");
      assert.equal(result.restarts, 0);
      assert.isUndefined(result.state);
    }),
  );

  it.effect("puts it in place itself without a service", () =>
    Effect.gen(function* () {
      const result = yield* update({});
      assert.isTrue(result.succeeded, result.failure);
      assert.equal(result.live, "rebuilt");
      assert.deepEqual(result.entries, [version]);
    }),
  );

  it.effect("leaves the swap to the restarted service", () =>
    Effect.gen(function* () {
      const result = yield* update({ service: "committed" });
      assert.isTrue(result.succeeded, result.failure);
      assert.equal(result.restarts, 1);
      assert.equal(result.live, "");
      assert.include(result.entries, result.hotfix.directory);
    }),
  );

  it.effect("says so when the service went back to the build before it", () =>
    Effect.gen(function* () {
      const result = yield* update({ service: "rolled-back" });
      assert.include(result.failure, "did not start (candidate-exited:1)");
    }),
  );

  it.effect("waits for the next restart when the service may not restart now", () =>
    Effect.gen(function* () {
      const result = yield* update({ service: "committed", assumeYes: false });
      assert.isTrue(result.succeeded, result.failure);
      assert.equal(result.restarts, 0);
      assert.deepEqual(result.state, { ...result.hotfix, phase: "staged" });
    }),
  );

  it.effect("does not disturb a build the service is still trying out", () =>
    Effect.gen(function* () {
      const result = yield* update({ service: "committed", before: "swapped" });
      assert.include(result.failure, "still trying out the last build");
      assert.equal(result.restarts, 0);
    }),
  );
});
