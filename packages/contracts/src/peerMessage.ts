import * as Schema from "effect/Schema";

import {
  EnvironmentId,
  MessageId,
  NonNegativeInt,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";

/** Served apart from `/mcp` and the link routes, so a peer's token opens nothing else. */
export const PEER_MESSAGE_ROUTE_PREFIX = "/api/peer-messages/";
export const PEER_MESSAGE_PAIR_ROUTE = `${PEER_MESSAGE_ROUTE_PREFIX}v1/pair`;
export const PEER_MESSAGE_THREADS_ROUTE = `${PEER_MESSAGE_ROUTE_PREFIX}v1/threads`;
export const PEER_MESSAGE_THREAD_ROUTE = `${PEER_MESSAGE_THREADS_ROUTE}/:threadId`;
export const PEER_MESSAGE_SEND_ROUTE = `${PEER_MESSAGE_ROUTE_PREFIX}v1/send`;
/** Sent only when leaving. Identifies the reverse grant the other server can now forget. */
export const PEER_MESSAGE_REVOKED_GRANT_HEADER = "x-t3-peer-revoked-grant";
export const PEER_MESSAGE_LINK_ROUTE = `${PEER_MESSAGE_ROUTE_PREFIX}v1/link`;

/** A reply to a reply is delivered; anything further is refused, so two agents cannot loop. */
export const MAX_PEER_HOPS = 2;
export const MAX_PEER_MESSAGE_BYTES = 16 * 1024;

export const PeerId = TrimmedNonEmptyString.check(
  Schema.isMaxLength(64),
  Schema.isPattern(/^[a-zA-Z0-9_-]+$/),
).pipe(Schema.brand("PeerId"));
export type PeerId = typeof PeerId.Type;

/** What the receiving user calls the sender. One line, since it opens the stored message. */
export const PeerOwnerLabel = TrimmedNonEmptyString.check(
  Schema.isMaxLength(64),
  Schema.isPattern(/^[^\p{C}\p{Zl}\p{Zp}[\]]+$/u),
);
export type PeerOwnerLabel = typeof PeerOwnerLabel.Type;

/** A thread id from someone else's server. The receiving agent reads it, so it is only an id. */
export const PeerThreadRef = ThreadId.check(
  Schema.isMaxLength(256),
  Schema.isPattern(/^[a-zA-Z0-9:._-]+$/),
);

/** The other person whose agent sent a message. Only the receiving server sets it. */
export const PeerMessageOwner = Schema.Struct({
  peerId: PeerId,
  label: PeerOwnerLabel,
  hopCount: NonNegativeInt,
  /** Opaque pairing generation, distinct from the stable id used for replies. */
  grantId: Schema.optionalKey(PeerId),
  /** The owner asked to read a peer, so this turn uses the outbound grant only. */
  fromRead: Schema.optionalKey(Schema.Boolean),
  /** The sending machine checked for an answer before moving this run-less history. */
  answeredBeforeMove: Schema.optionalKey(Schema.Literal(true)),
  /** The sender's own thread, when it asked for an answer there. */
  replyThreadId: Schema.optional(PeerThreadRef),
});
export type PeerMessageOwner = typeof PeerMessageOwner.Type;

export const PeerMessagePairRequest = Schema.Struct({
  code: TrimmedNonEmptyString.check(Schema.isMaxLength(256)),
  environmentId: EnvironmentId,
});
export type PeerMessagePairRequest = typeof PeerMessagePairRequest.Type;

export const PeerMessagePairResult = Schema.Struct({
  token: TrimmedNonEmptyString,
  /** Public identifier of this grant, never accepted in place of the bearer token. */
  grantId: Schema.optionalKey(PeerId),
  grantExpiresAt: Schema.optionalKey(Schema.DateTimeUtc),
  environmentId: EnvironmentId,
});
export type PeerMessagePairResult = typeof PeerMessagePairResult.Type;

export const PeerMessageThread = Schema.Struct({
  threadId: ThreadId,
  title: Schema.String,
  status: Schema.String,
  messageable: Schema.Boolean,
  updatedAt: Schema.DateTimeUtc,
});
export type PeerMessageThread = typeof PeerMessageThread.Type;

export const PeerMessageThreadPage = Schema.Struct({
  threads: Schema.Array(PeerMessageThread),
  nextCursor: Schema.NullOr(Schema.String),
});
export type PeerMessageThreadPage = typeof PeerMessageThreadPage.Type;

export const PeerMessageThreadItem = Schema.Struct({
  position: NonNegativeInt,
  role: Schema.Literals(["user", "assistant"]),
  text: Schema.String,
  createdAt: Schema.DateTimeUtc,
});
export type PeerMessageThreadItem = typeof PeerMessageThreadItem.Type;

export const PeerMessageThreadDetail = Schema.Struct({
  threadId: ThreadId,
  title: Schema.String,
  items: Schema.Array(PeerMessageThreadItem),
  /** Pass as `beforePosition` for older messages; null at the start of the thread. */
  beforePosition: Schema.NullOr(NonNegativeInt),
});
export type PeerMessageThreadDetail = typeof PeerMessageThreadDetail.Type;

export const PeerMessageSendRequest = Schema.Struct({
  messageId: MessageId.check(Schema.isMaxLength(256)),
  threadId: PeerThreadRef,
  text: Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(MAX_PEER_MESSAGE_BYTES)),
  replyThreadId: Schema.optionalKey(PeerThreadRef),
  hopCount: NonNegativeInt,
});
export type PeerMessageSendRequest = typeof PeerMessageSendRequest.Type;

export const PeerMessageSendResult = Schema.Struct({
  receipt: Schema.Literals(["queued", "duplicate"]),
});
export type PeerMessageSendResult = typeof PeerMessageSendResult.Type;

export const PeerMessageRefusal = Schema.Literals([
  "not_found",
  "not_messageable",
  "hop_limit",
  "too_long",
  "too_many",
  "held",
]);
export type PeerMessageRefusal = typeof PeerMessageRefusal.Type;

/** What `t3 peer` asks the running server for. */
export const PeerInviteInput = Schema.Struct({
  label: PeerOwnerLabel,
  /** Access ends then even if the code was redeemed later. Omit for access until revoked. */
  grantExpiresAt: Schema.optionalKey(Schema.DateTimeUtc),
  /** Lets the peer message threads that run commands without asking. */
  allowFullAccess: Schema.Boolean,
});
export type PeerInviteInput = typeof PeerInviteInput.Type;
export const PeerInviteResult = Schema.Struct({
  code: TrimmedNonEmptyString,
  environmentId: EnvironmentId,
  expiresAt: Schema.DateTimeUtc,
});
export type PeerInviteResult = typeof PeerInviteResult.Type;

export const PeerJoinInput = Schema.Struct({
  label: PeerOwnerLabel,
  url: TrimmedNonEmptyString.check(Schema.isMaxLength(2048)),
  code: TrimmedNonEmptyString.check(Schema.isMaxLength(256)),
  environmentId: EnvironmentId,
});
export type PeerJoinInput = typeof PeerJoinInput.Type;

export const PeerSummary = Schema.Struct({
  peerId: PeerId,
  label: PeerOwnerLabel,
  environmentId: EnvironmentId,
  /** They may read and message threads here. */
  canReachHere: Schema.Boolean,
  grantExpiresAt: Schema.optionalKey(Schema.DateTimeUtc),
  outboundExpiresAt: Schema.optionalKey(Schema.DateTimeUtc),
  allowFullAccess: Schema.Boolean,
  /** Where agents here read and message their threads, once joined. */
  url: Schema.NullOr(Schema.String),
});
export type PeerSummary = typeof PeerSummary.Type;
export const PeerList = Schema.Struct({ peers: Schema.Array(PeerSummary) });

export const PeerRevokeInput = Schema.Struct({ peerId: PeerId });
export const PeerRevokeResult = Schema.Struct({
  revoked: Schema.Boolean,
  /** The other side did not confirm dropping our access, so its user should revoke it too. */
  unconfirmed: Schema.Boolean,
});
export type PeerRevokeResult = typeof PeerRevokeResult.Type;
