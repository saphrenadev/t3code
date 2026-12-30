import * as NodeServices from "@effect/platform-node/NodeServices";
import { CommandId, EnvironmentId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { PeerId } from "@t3tools/contracts/peerMessage";
import { assert, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import * as ServerConfig from "../config.ts";
import { withdrawGrants } from "./peerGrants.ts";
import * as PeerMessageStore from "./PeerMessageStore.ts";

const layerConfig = () =>
  ServerConfig.layerTest(process.cwd(), { prefix: "t3-peer-messages-test-" });
const statePath = Effect.gen(function* () {
  const path = yield* Path.Path;
  return path.join((yield* ServerConfig.ServerConfig).stateDir, "peer-messages.json");
});
const grant = (name: string): PeerMessageStore.PeerInboundGrant => ({
  peerId: PeerId.make(name),
  label: "Nathaniel's agent",
  environmentId: EnvironmentId.make(`env-${name}`),
  tokenHash: "a".repeat(64),
  allowFullAccess: false,
  createdAt: DateTime.makeUnsafe("2026-12-29T00:00:00Z"),
});
const add = (store: PeerMessageStore.PeerMessageStoreShape, name: string) =>
  store.modify((state) => [
    state.inbound.length,
    { ...state, inbound: [...state.inbound, grant(name)] },
  ]);

it.layer(NodeServices.layer)("PeerMessageStore", (it) => {
  it.effect("keeps every concurrent change, owner-only, across a restart", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const store = yield* PeerMessageStore.make;
      yield* Effect.forEach(
        Array.from({ length: 20 }, (_, index) => `p${index}`),
        (name) => add(store, name),
        { concurrency: "unbounded" },
      );
      const reopened = yield* (yield* PeerMessageStore.make).get;
      assert.deepEqual(reopened, yield* store.get);
      assert.equal(reopened.inbound.length, 20);
      assert.equal(reopened.revision, 20);
      assert.equal((yield* fs.stat(yield* statePath)).mode & 0o777, 0o600);
    }).pipe(Effect.provide(layerConfig())),
  );

  it.effect("matches revocation to the exact grants, even after re-pairing", () =>
    Effect.gen(function* () {
      const store = yield* PeerMessageStore.make;
      const inbound = grant("current");
      const { peerId, environmentId, label, createdAt } = inbound;
      const outbound: PeerMessageStore.PeerOutboundGrant = {
        peerId,
        environmentId,
        label,
        createdAt,
        grantId: PeerId.make("local"),
        issuedGrantId: PeerId.make("latest"),
        secretName: "active",
        url: "https://peer.example",
      };
      const pending = (kind: "message" | "continuation"): PeerMessageStore.QueuedPeerMessage => ({
        kind,
        owner: { peerId, label, hopCount: 0 },
        receivedAt: createdAt,
        commandId: CommandId.make(kind),
        messageId: MessageId.make(kind),
        threadId: ThreadId.make(kind),
        text: "queued",
      });
      const seed = () =>
        store.modify((state) => [
          undefined,
          {
            ...state,
            inbound: [inbound],
            outbound: [outbound],
            queue: [pending("message"), pending("continuation")],
          },
        ]);
      yield* seed();
      const previous = { ...inbound, tokenHash: "b".repeat(64) };
      const unchanged = yield* store.get;
      yield* withdrawGrants(store, peerId, {
        by: "peer",
        authenticated: previous,
        receipt: "latest",
      });
      yield* withdrawGrants(store, peerId, { by: "refusal", secretName: "superseded" });
      assert.deepEqual(yield* store.get, unchanged);
      for (const receipt of [undefined, "superseded"]) {
        yield* seed();
        yield* withdrawGrants(store, peerId, { by: "peer", authenticated: inbound, receipt });
        const state = yield* store.get;
        assert.deepEqual(state.inbound, []);
        assert.deepEqual(state.outbound, [outbound]);
        assert.deepEqual(state.queue, [pending("continuation")]);
      }
      yield* seed();
      yield* withdrawGrants(store, peerId, { by: "refusal", secretName: "active" });
      const refused = yield* store.get;
      assert.deepEqual(refused.inbound, [inbound]);
      assert.deepEqual(refused.outbound, []);
      assert.deepEqual(refused.queue, [pending("message")]);
      yield* seed();
      yield* withdrawGrants(store, peerId, {
        by: "peer",
        authenticated: inbound,
        receipt: "latest",
      });
      const after = yield* (yield* PeerMessageStore.make).get;
      assert.deepEqual(after.inbound, []);
      assert.deepEqual(after.outbound, []);
      assert.deepEqual(after.queue, []);
    }).pipe(Effect.provide(layerConfig())),
  );

  it.effect("refuses every use of a file it cannot read, and leaves it as it was", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      for (const contents of ["{", '{"version":2}', ""]) {
        yield* fs.writeFileString(yield* statePath, contents);
        const store = yield* PeerMessageStore.make;
        assert.equal((yield* Effect.flip(store.get)).operation, "read");
        assert.equal((yield* Effect.flip(add(store, "p"))).operation, "read");
        assert.equal(yield* fs.readFileString(yield* statePath), contents);
      }
    }).pipe(Effect.provide(layerConfig())),
  );

  it.effect("keeps the old state when a save fails", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const store = yield* PeerMessageStore.make;
      const path = yield* statePath;
      yield* fs.makeDirectory(path);
      assert.equal((yield* Effect.flip(add(store, "p"))).operation, "write");
      assert.deepEqual((yield* store.get).inbound, []);
      yield* fs.remove(path, { recursive: true });
      yield* add(store, "p");
      assert.equal((yield* store.get).inbound.length, 1);
    }).pipe(Effect.provide(layerConfig())),
  );

  it.effect("holds while the switch file exists", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const store = yield* PeerMessageStore.make;
      assert.isFalse(yield* store.onHold);
      yield* fs.writeFileString(store.holdPath, "");
      assert.isTrue(yield* store.onHold);
      yield* fs.remove(store.holdPath);
      assert.isFalse(yield* store.onHold);
    }).pipe(Effect.provide(layerConfig())),
  );

  it.effect("refuses every use when no store is provided", () =>
    Effect.gen(function* () {
      const store = yield* PeerMessageStore.PeerMessageStore;
      assert.equal((yield* Effect.flip(store.get)).operation, "disabled");
      assert.equal((yield* Effect.flip(add(store, "p"))).operation, "disabled");
    }),
  );
});
