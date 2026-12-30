import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { PeerId } from "@t3tools/contracts/peerMessage";
import * as NetService from "@t3tools/shared/Net";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as TestConsole from "effect/testing/TestConsole";

import { makeThread, threadCreatedEvent } from "../../testkit/PersistenceFixtures.ts";
import { runCliWith } from "../binCli.ts";
import * as ServerConfig from "../config.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { layerEventSink } from "../orchestration-v2/runtimeLayer.ts";
import * as PeerMessageStore from "../peerMessage/PeerMessageStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { parsePeerInvite } from "./peer.ts";

const layerCliRuntime = Layer.mergeAll(
  NodeServices.layer,
  NodeCrypto.layer,
  NetService.layer,
  FetchHttpClient.layer,
);

it("reads an invite only when it is whole", () => {
  assert.deepEqual(parsePeerInvite(" https://box.example/#t3-peer=env%3Aone.c0-de_ "), {
    url: "https://box.example",
    environmentId: "env:one",
    code: "c0-de_",
  } as never);
  for (const invite of [
    "",
    "c0de",
    "https://box.example/",
    "https://box.example/#t3-peer=env",
    "https://box.example/#t3-peer=%ZZ.code",
    "https://box.example/#t3-peer=%20.code",
    "http://box.example/#t3-peer=env.code",
    "https://name@box.example/#t3-peer=env.code",
  ]) {
    assert.isUndefined(parsePeerInvite(invite), invite);
  }
});

it.effect("quarantine archives only the threads that hold a peer's text", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-peer-cli-" });
    const now = DateTime.makeUnsafe("2026-12-29T10:00:00Z");
    const [clean, tainted] = [ThreadId.make("clean"), ThreadId.make("tainted")];
    const layerHome = Layer.mergeAll(layerEventSink, ProjectionStore.layer).pipe(
      Layer.provideMerge(SqlitePersistence.layerConfig),
      Layer.provideMerge(PeerMessageStore.layer),
      Layer.provide(ServerConfig.layerTest(process.cwd(), baseDir)),
      Layer.provide(layerCliRuntime),
    );
    const archivedThreads = Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const [one, two] = [
        yield* projections.getThread(clean),
        yield* projections.getThread(tainted),
      ];
      const { quarantined } = yield* (yield* PeerMessageStore.PeerMessageStore).get;
      return { clean: one.archivedAt, tainted: two.archivedAt, quarantined };
    });

    yield* Effect.gen(function* () {
      const events = yield* EventSink.EventSinkV2;
      yield* events.write({
        events: [clean, tainted].map((id) =>
          threadCreatedEvent(`create-${id}`, makeThread(id, now)),
        ),
      });
      const store = yield* PeerMessageStore.PeerMessageStore;
      yield* store.modify((state) => [
        undefined,
        {
          ...state,
          threads: {
            [tainted]: {
              active: { peerId: PeerId.make("n"), label: "Nathaniel", hopCount: 0, since: now },
              runIds: [],
              peerRunIds: [],
              itemIds: [],
              releasedItemIds: [],
            },
          },
        },
      ]);
    }).pipe(Effect.provide(layerHome));

    const quarantine = runCliWith(
      ["peer", "quarantine", "--offline", "--json", "--base-dir", baseDir],
      {
        version: "0.0.0",
      },
    );
    const before = (yield* TestConsole.logLines).length;
    yield* quarantine;
    yield* quarantine;
    const printed = (yield* TestConsole.logLines)
      .slice(before)
      .map((line) => JSON.parse(String(line)));
    assert.deepEqual(printed, [{ archived: 1 }, { archived: 0 }]);

    const after = yield* archivedThreads.pipe(Effect.provide(layerHome));
    assert.isNull(after.clean);
    assert.isNotNull(after.tainted);
    assert.deepEqual(after.quarantined, [{ threadId: tainted, archivedAt: after.tainted! }]);
  }).pipe(Effect.provide(layerCliRuntime), Effect.scoped),
);

it.effect("uses the stopped home's grants for invites, listing and revocation", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-peer-offline-" });
    const run = (...args: Array<string>) =>
      runCliWith(["peer", ...args, "--json", "--base-dir", baseDir], { version: "0.0.0" });
    const before = (yield* TestConsole.logLines).length;
    yield* run("invite", "Nathaniel", "--url", "https://box.example", "--grant-ttl", "5m");
    const layerHome = ServerConfig.layerTest(process.cwd(), baseDir);
    yield* Effect.gen(function* () {
      const store = yield* PeerMessageStore.make;
      const state = yield* store.get;
      assert.strictEqual(state.invites.length, 1);
      const invite = state.invites[0]!;
      const now = yield* DateTime.now;
      assert.strictEqual(invite.grantExpiresAt?.epochMilliseconds, now.epochMilliseconds + 300_000);
      assert.deepEqual(invite.expiresAt, invite.grantExpiresAt);
      yield* store.modify((current) => [
        undefined,
        {
          ...current,
          invites: [],
          inbound: [
            {
              peerId: invite.peerId,
              label: invite.label,
              grantId: invite.peerId,
              environmentId: EnvironmentId.make("env-theirs"),
              allowFullAccess: false,
              createdAt: now,
              tokenHash: "0".repeat(64),
              expiresAt: invite.grantExpiresAt!,
            },
          ],
        },
      ]);
    }).pipe(Effect.provide(layerHome));
    yield* run("list");
    yield* run("revoke", "Nathaniel");
    yield* run("list");
    const printed = (yield* TestConsole.logLines)
      .slice(before)
      .map((line) => JSON.parse(String(line)));
    assert.strictEqual(printed.length, 4);
    assert.match(printed[0].invite, /^https:\/\/box\.example\/#t3-peer=/);
    assert.strictEqual(printed[1].peers[0].label, "Nathaniel");
    assert.isTrue(printed[1].peers[0].canReachHere);
    assert.strictEqual(printed[1].peers[0].grantExpiresAt, printed[0].grantExpiresAt);
    assert.deepEqual(printed[2], { revoked: true, unconfirmed: false });
    assert.deepEqual(printed[3], { peers: [] });
  }).pipe(Effect.provide(layerCliRuntime), Effect.scoped),
);
