import {
  CommandId,
  EnvironmentId,
  MessageId,
  NonNegativeInt,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { PeerId, PeerMessageOwner, PeerOwnerLabel } from "@t3tools/contracts/peerMessage";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import * as ServerConfig from "../config.ts";

const TokenHash = Schema.String.check(Schema.isPattern(/^[a-f0-9]{64}$/));

const PeerInvite = Schema.Struct({
  codeHash: TokenHash,
  grantExpiresAt: Schema.optionalKey(Schema.DateTimeUtc),
  peerId: PeerId,
  label: PeerOwnerLabel,
  allowFullAccess: Schema.Boolean,
  expiresAt: Schema.DateTimeUtc,
});

/** Someone else's environment that may read and message threads here. Revoking removes it. */
export const PeerInboundGrant = Schema.Struct({
  peerId: PeerId,
  label: PeerOwnerLabel,
  environmentId: EnvironmentId,
  tokenHash: TokenHash,
  allowFullAccess: Schema.Boolean,
  createdAt: Schema.DateTimeUtc,
  grantId: Schema.optionalKey(PeerId),
  expiresAt: Schema.optionalKey(Schema.DateTimeUtc),
});
export type PeerInboundGrant = typeof PeerInboundGrant.Type;

/** An environment this one may read and message. Its token is in the secret store. */
export const PeerOutboundGrant = Schema.Struct({
  peerId: PeerId,
  label: PeerOwnerLabel,
  environmentId: EnvironmentId,
  url: TrimmedNonEmptyString,
  secretName: TrimmedNonEmptyString,
  /** Issuer's receipt. Local work remains bound to our independently generated grantId. */
  issuedGrantId: Schema.optionalKey(PeerId),
  createdAt: Schema.DateTimeUtc,
  grantId: Schema.optionalKey(PeerId),
  expiresAt: Schema.optionalKey(Schema.DateTimeUtc),
});
export type PeerOutboundGrant = typeof PeerOutboundGrant.Type;

/** A message no run has taken yet. It stays out of the database, where stock T3 would run it. */
export const QueuedPeerMessage = Schema.Struct({
  kind: Schema.Literals(["message", "continuation"]),
  owner: PeerMessageOwner,
  threadId: ThreadId,
  commandId: CommandId,
  messageId: MessageId,
  /** As stored in the thread, sender line included. */
  text: Schema.String,
  receivedAt: Schema.DateTimeUtc,
});
export type QueuedPeerMessage = typeof QueuedPeerMessage.Type;

export const PeerThreadTaint = Schema.Struct({
  /** Set while the thread's session may still hold a peer's text. */
  active: Schema.NullOr(
    Schema.Struct({
      ...PeerMessageOwner.fields,
      since: Schema.DateTimeUtc,
      /** Thread or source was closed before the adapter could start. Reopening does not retry it. */
      withdrawn: Schema.optionalKey(Schema.Boolean),
    }),
  ),
  /** Runs that had a peer's text in their session. What they wrote stays hidden from peers. */
  runIds: Schema.Array(RunId),
  /** The runs that answer a peer's message themselves. They never resume. */
  peerRunIds: Schema.Array(RunId),
  /** Replies outside any run in `runIds`, written while taint was active. */
  itemIds: Schema.Array(TurnItemId),
  releasedItemIds: Schema.Array(TurnItemId),
});
export type PeerThreadTaint = typeof PeerThreadTaint.Type;

const PeerMessageState = Schema.Struct({
  version: Schema.Literal(1),
  revision: NonNegativeInt,
  invites: Schema.Array(PeerInvite),
  inbound: Schema.Array(PeerInboundGrant),
  outbound: Schema.Array(PeerOutboundGrant),
  queue: Schema.Array(QueuedPeerMessage),
  threads: Schema.Record(ThreadId, PeerThreadTaint),
  /** Archived here while a build without peer support ran, to be unarchived after it. */
  quarantined: Schema.Array(Schema.Struct({ threadId: ThreadId, archivedAt: Schema.DateTimeUtc })),
});
export type PeerMessageState = typeof PeerMessageState.Type;

const emptyState: PeerMessageState = {
  version: 1,
  revision: 0,
  invites: [],
  inbound: [],
  outbound: [],
  queue: [],
  threads: {},
  quarantined: [],
};

export class PeerMessageStoreError extends Schema.TaggedError<PeerMessageStoreError>()(
  "PeerMessageStoreError",
  {
    operation: Schema.Literals(["read", "write", "disabled"]),
    path: Schema.String,
    cause: Schema.optionalKey(Schema.Defect()),
  },
) {
  override get message(): string {
    return this.operation === "disabled"
      ? "Peer messages are not available on this server."
      : `Failed to ${this.operation} peer messages at ${this.path}.`;
  }
}

const StateJson = Schema.fromJsonString(Schema.toCodecJson(PeerMessageState));
const decodeState = Schema.decodeUnknownEffect(StateJson);
const encodeState = Schema.encodeEffect(StateJson);

const disabled = new PeerMessageStoreError({ operation: "disabled", path: "" });

export interface PeerMessageStoreShape {
  readonly holdPath: string;
  readonly get: Effect.Effect<PeerMessageState, PeerMessageStoreError>;
  /** Saves the state `change` returns before any reader sees it. */
  readonly modify: <A>(
    change: (state: PeerMessageState) => readonly [A, PeerMessageState],
  ) => Effect.Effect<A, PeerMessageStoreError>;
  /** A version switch is unproven: nothing may be delivered, cleared or unarchived until it ends. */
  readonly onHold: Effect.Effect<boolean, PeerMessageStoreError>;
}

/**
 * Peer grants, waiting peer messages and which threads hold a peer's text. The server is the only
 * writer while it runs. Without a layer it refuses every use, so nothing runs a peer's message.
 */
export const PeerMessageStore = Context.Reference<PeerMessageStoreShape>(
  "t3/peerMessage/PeerMessageStore",
  {
    defaultValue: () => ({
      holdPath: "",
      get: Effect.fail(disabled),
      modify: () => Effect.fail(disabled),
      onHold: Effect.fail(disabled),
    }),
  },
);

export const make = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { stateDir } = yield* ServerConfig.ServerConfig;
  const statePath = path.join(stateDir, "peer-messages.json");
  const holdPath = path.join(stateDir, ".peer-messages-hold");
  const writing = yield* Semaphore.make(1);

  // An unreadable file fails every use instead of starting empty, which would drop taint.
  const loaded = yield* fs.readFileString(statePath).pipe(
    Effect.flatMap(decodeState),
    Effect.catchIf(
      (cause) => cause._tag === "PlatformError" && cause.reason._tag === "NotFound",
      () => Effect.succeed(emptyState),
    ),
    Effect.mapError(
      (cause) => new PeerMessageStoreError({ operation: "read", path: statePath, cause }),
    ),
    Effect.tapError((error) => Effect.logError("Peer messages are off", error)),
    Effect.result,
  );
  const current = yield* Ref.make(loaded);
  const get = Ref.get(current).pipe(Effect.flatMap(Effect.fromResult));

  const save = (state: PeerMessageState) =>
    encodeState(state).pipe(
      Effect.flatMap((contents) =>
        writeFileStringAtomically({ filePath: statePath, contents: `${contents}\n` }),
      ),
      Effect.provideService(FileSystem.FileSystem, fs),
      Effect.provideService(Path.Path, path),
      Effect.mapError(
        (cause) => new PeerMessageStoreError({ operation: "write", path: statePath, cause }),
      ),
    );

  return {
    holdPath,
    get,
    modify: (change) =>
      get.pipe(
        Effect.flatMap((state) => {
          const [result, next] = change(state);
          if (next === state) return Effect.succeed(result);
          const revised = { ...next, revision: state.revision + 1 };
          return save(revised).pipe(
            Effect.andThen(Ref.set(current, Result.succeed(revised))),
            Effect.as(result),
          );
        }),
        Effect.uninterruptible,
        writing.withPermit,
      ),
    onHold: fs
      .exists(holdPath)
      .pipe(
        Effect.mapError(
          (cause) => new PeerMessageStoreError({ operation: "read", path: holdPath, cause }),
        ),
      ),
  } satisfies PeerMessageStoreShape;
});

export const layer = Layer.effect(PeerMessageStore, make);
