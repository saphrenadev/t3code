import type { PeerId, PeerInviteInput, PeerJoinInput } from "@t3tools/contracts/peerMessage";
import type * as Digest from "effect/crypto/Digest";
import type * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { layerEventSink } from "../orchestration-v2/runtimeLayer.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { issueInvite, listPeers, peerSummary, revokeInbound } from "../peerMessage/peerGrants.ts";
import * as PeerMessageClient from "../peerMessage/PeerMessageClient.ts";
import * as PeerMessageStore from "../peerMessage/PeerMessageStore.ts";
import { quarantineThreads, taintedThreadIds } from "../peerMessage/peerQuarantine.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";

/** Opens the database in this process. Import it lazily: it loads most of the server. */
export const quarantineOffline = Effect.gen(function* () {
  const store = yield* PeerMessageStore.PeerMessageStore;
  if (taintedThreadIds(yield* store.get).length === 0) return 0;
  return yield* quarantineThreads().pipe(
    // Built after acquireServerOwnership; layerCliConfig would contend with this process's own lock.
    Effect.provide(
      Layer.merge(layerEventSink, ProjectionStore.layer).pipe(
        Layer.provide(SqlitePersistence.layerConfig),
      ),
    ),
  );
}).pipe(Effect.provide(PeerMessageStore.layer));

/** The server ownership lock is held before either store or its grants are loaded. */
export const offlinePeers = Effect.gen(function* () {
  const store = yield* PeerMessageStore.PeerMessageStore;
  const client = yield* PeerMessageClient.PeerMessageClient;
  const identity = yield* ServerEnvironment.ServerEnvironmentIdentity;
  const environmentId = yield* identity.getEnvironmentId;
  const services = yield* Effect.context<Digest.Digest | SecureRandom.SecureRandom>();
  const invite = (input: PeerInviteInput) =>
    issueInvite(store, input).pipe(
      Effect.provide(services),
      Effect.map((issued) => ({ ...issued, environmentId })),
    );
  const join = Effect.fn("peer.offline.join")(function* (input: PeerJoinInput) {
    const { peerId } = yield* client.join(input);
    const joined = peerSummary(yield* store.get, peerId, yield* DateTime.now);
    if (joined === undefined)
      return yield* new PeerMessageClient.PeerMessageClientError({
        detail: "The peer was removed while joining.",
      });
    return joined;
  });
  const list = Effect.gen(function* () {
    return listPeers(yield* store.get, yield* DateTime.now);
  });
  const revoke = Effect.fn("peer.offline.revoke")(function* (peerId: PeerId) {
    const revoked = yield* revokeInbound(store, peerId);
    const { left, confirmed } = yield* client.leave(peerId);
    return { revoked: revoked || left, unconfirmed: !confirmed };
  });
  return { invite, join, list, revoke };
}).pipe(Effect.provide(PeerMessageClient.layer.pipe(Layer.provideMerge(PeerMessageStore.layer))));
