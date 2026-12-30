import {
  PeerId,
  type PeerInviteInput,
  type PeerMessageOwner,
  type PeerSummary,
} from "@t3tools/contracts/peerMessage";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Hex from "effect/encoding/Hex";

import type {
  PeerInboundGrant,
  PeerMessageState,
  PeerMessageStoreShape,
  PeerOutboundGrant,
} from "./PeerMessageStore.ts";

const INVITE_TTL = Duration.minutes(10);

export const unexpired = (grant: Pick<PeerInboundGrant, "expiresAt">, now: DateTime.Utc) =>
  grant.expiresAt === undefined || DateTime.isGreaterThan(grant.expiresAt, now);

/** A new invite for the same environment cannot authorize an old message or read. */
export const currentGrant = <A extends PeerInboundGrant | PeerOutboundGrant>(
  grants: ReadonlyArray<A>,
  owner: Pick<PeerMessageOwner, "peerId" | "grantId">,
  now: DateTime.Utc,
) =>
  grants.find(
    (grant) =>
      grant.peerId === owner.peerId && grant.grantId === owner.grantId && unexpired(grant, now),
  );

export const issueInvite = Effect.fn("peerGrants.issueInvite")(function* (
  store: PeerMessageStoreShape,
  input: PeerInviteInput,
) {
  const random = yield* SecureRandom.SecureRandom;
  const digest = yield* Digest.Digest;
  const code = Base64Url.encode(yield* random.randomBytes(24).pipe(Effect.orDie));
  const peerId = PeerId.make(Base64Url.encode(yield* random.randomBytes(9).pipe(Effect.orDie)));
  const codeHash = yield* digest
    .digest(Digest.sha256, new TextEncoder().encode(code))
    .pipe(Effect.map(Hex.encode), Effect.orDie);
  const now = yield* DateTime.now;
  const limit = DateTime.addDuration(now, INVITE_TTL);
  const expiresAt =
    input.grantExpiresAt !== undefined && DateTime.isLessThan(input.grantExpiresAt, limit)
      ? input.grantExpiresAt
      : limit;
  yield* store.modify((state) => [
    undefined,
    {
      ...state,
      invites: [
        ...state.invites.filter((each) => DateTime.isGreaterThan(each.expiresAt, now)),
        { ...input, codeHash, peerId, expiresAt },
      ],
    },
  ]);
  return { code, expiresAt };
});

/** A peer leaving can remove only the grant that authenticated its request. */
export const revokeInbound = (
  store: PeerMessageStoreShape,
  peerId: PeerId,
  authenticated?: PeerInboundGrant,
) =>
  store.modify((state) => {
    const inbound = state.inbound.filter(
      (each) =>
        each.peerId !== peerId ||
        (authenticated !== undefined && each.tokenHash !== authenticated.tokenHash),
    );
    if (inbound.length === state.inbound.length) return [false, state];
    return [
      true,
      {
        ...state,
        inbound,
        queue: state.queue.filter(
          (each) => each.kind !== "message" || each.owner.peerId !== peerId,
        ),
      },
    ];
  });

export const peerSummary = (
  state: PeerMessageState,
  peerId: PeerId,
  now: DateTime.Utc,
): PeerSummary | undefined => {
  const inbound = state.inbound.find((each) => each.peerId === peerId);
  const outbound = state.outbound.find((each) => each.peerId === peerId);
  const grant = inbound ?? outbound;
  if (grant === undefined) return undefined;
  const canReachHere = inbound !== undefined && unexpired(inbound, now);
  return {
    peerId,
    label: grant.label,
    environmentId: grant.environmentId,
    canReachHere,
    allowFullAccess: canReachHere && inbound.allowFullAccess,
    ...(inbound?.expiresAt === undefined ? {} : { grantExpiresAt: inbound.expiresAt }),
    ...(outbound?.expiresAt === undefined ? {} : { outboundExpiresAt: outbound.expiresAt }),
    url: outbound !== undefined && unexpired(outbound, now) ? outbound.url : null,
  };
};

export const listPeers = (state: PeerMessageState, now: DateTime.Utc) => {
  const peerIds = new Set([...state.inbound, ...state.outbound].map((each) => each.peerId));
  return { peers: [...peerIds].flatMap((peerId) => peerSummary(state, peerId, now) ?? []) };
};
