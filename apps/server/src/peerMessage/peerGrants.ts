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

type Withdrawal =
  | { readonly by: "owner" }
  | {
      readonly by: "peer";
      readonly authenticated: PeerInboundGrant;
      readonly receipt: string | undefined;
    }
  | { readonly by: "refusal"; readonly secretName: string };

interface RemovedGrants {
  readonly inbound: PeerInboundGrant | undefined;
  readonly outbound: PeerOutboundGrant | undefined;
}

/** Decide what to remove and cancel its queued work in the same store transaction.
 * An old DELETE or a late response can never undo a fresh pairing. */
export const withdrawGrants = (store: PeerMessageStoreShape, peerId: PeerId, reason: Withdrawal) =>
  store.modify<RemovedGrants>((state) => {
    const incoming = state.inbound.find((grant) => grant.peerId === peerId);
    const outgoing = state.outbound.find((grant) => grant.peerId === peerId);
    const unchanged = [{ inbound: undefined, outbound: undefined }, state] as const;
    let inbound = incoming;
    let outbound = outgoing;
    if (reason.by === "peer") {
      if (
        incoming === undefined ||
        reason.authenticated.peerId !== peerId ||
        incoming.tokenHash !== reason.authenticated.tokenHash
      )
        return unchanged;
      // With an older server we have no receipt. Keep the other direction until a
      // request using that particular grant receives a definitive refusal.
      if (
        reason.receipt === undefined ||
        outgoing?.issuedGrantId !== reason.receipt ||
        outgoing.environmentId !== incoming.environmentId
      )
        outbound = undefined;
    } else if (reason.by === "refusal") {
      if (outgoing?.secretName !== reason.secretName) return unchanged;
      inbound = undefined;
    }
    if (!inbound && !outbound) return unchanged;
    return [
      { inbound, outbound },
      {
        ...state,
        inbound: state.inbound.filter((each) => each !== inbound),
        outbound: state.outbound.filter((each) => each !== outbound),
        queue: state.queue.filter((each) => {
          if (each.owner.peerId !== peerId) return true;
          return each.kind === "message" ? !inbound : !outbound;
        }),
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
