import type { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { PeerMessageOwner } from "@t3tools/contracts/peerMessage";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { type PeerAdmissionReads, peerRefusal } from "./peerAdmission.ts";
import { currentGrant } from "./peerGrants.ts";
import type { PeerMessageStoreShape } from "./PeerMessageStore.ts";
import { activeTaint, isPeerRun } from "./peerTaint.ts";

interface PeerStart {
  readonly run: { readonly id: RunId; readonly threadId: ThreadId };
  readonly owner: PeerMessageOwner;
  readonly store: PeerMessageStoreShape;
  readonly thread: PeerAdmissionReads<unknown, never>["thread"];
  readonly isolation: ProviderAdapter.ProviderAdapterPeerIsolation | undefined;
}

/** Re-read after session startup, worktree restoration, or a retry. The grant that got
 * the message into the queue must still cover the actual session about to take it. */
export const mayStartPeerTurn = Effect.fn("peerTurnStart.mayStartPeerTurn")(
  function* (
    { run, owner, store, thread, isolation }: PeerStart,
    instanceId: ProviderInstanceId,
    driver: string,
  ) {
    if (isolation === undefined) return false;
    const state = yield* store.get;
    const kind = owner.fromRead === true ? "continuation" : "message";
    const reason = yield* peerRefusal(
      state,
      { owner, threadId: run.threadId, kind },
      {
        thread,
        driver: (selected) => Effect.succeed(selected === instanceId ? driver : ""),
      },
    );
    if (reason !== undefined || (yield* store.onHold)) return false;

    // These checks follow the ancestry reads. A concurrent revoke or replacement wins.
    const current = yield* store.get;
    const active = activeTaint(current, run.threadId);
    if (
      active === null ||
      active.withdrawn === true ||
      active.peerId !== owner.peerId ||
      active.grantId !== owner.grantId ||
      active.fromRead !== owner.fromRead ||
      !isPeerRun(current, run)
    )
      return false;
    const now = yield* DateTime.now;
    if (kind === "continuation")
      return !isolation.fullAccess && currentGrant(current.outbound, owner, now) !== undefined;
    const grant = currentGrant(current.inbound, owner, now);
    return grant !== undefined && (!isolation.fullAccess || grant.allowFullAccess);
  },
  Effect.orElseSucceed(() => false),
);

/** Only this run uses the wrapper. The session manager keeps its original session. */
export const guardPeerStart = (
  session: ProviderAdapter.ProviderAdapterSessionRuntime,
  input: PeerStart,
): ProviderAdapter.ProviderAdapterSessionRuntime => {
  const check = mayStartPeerTurn(input, session.instanceId, session.driver);
  const guard =
    <A extends Pick<ProviderAdapter.ProviderAdapterTurnInput, "providerThread">>(
      start: (turn: A) => Effect.Effect<void, ProviderAdapter.ProviderAdapterError>,
    ) =>
    (turn: A) =>
      check.pipe(
        Effect.flatMap((allowed) =>
          allowed
            ? start(turn)
            : Effect.fail(
                new ProviderAdapter.ProviderAdapterTurnStartError({
                  driver: session.driver,
                  threadId: input.run.threadId,
                  providerThreadId: turn.providerThread.id,
                  runId: input.run.id,
                  cause: "The thread or pairing no longer allows this message.",
                  refusedBeforePrompt: true,
                }),
              ),
        ),
      );
  return {
    ...session,
    startTurn: guard(session.startTurn),
    ...(session.resumeTurn === undefined ? {} : { resumeTurn: guard(session.resumeTurn) }),
    ...(session.compactThread === undefined ? {} : { compactThread: guard(session.compactThread) }),
  };
};
