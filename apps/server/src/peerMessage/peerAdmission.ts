import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2AppThread } from "@t3tools/contracts/orchestrationV2";
import type { PeerMessageOwner } from "@t3tools/contracts/peerMessage";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import { currentGrant } from "./peerGrants.ts";
import type { PeerMessageState, QueuedPeerMessage } from "./PeerMessageStore.ts";
import { isPeerReadable, type PeerVisibilityRecords } from "./peerVisibility.ts";

export const PeerRefusal = Schema.Literals([
  /** The peer may not know this thread exists, or no longer has a grant. */
  "hidden",
  "provider",
  "mode",
  "busy",
  "held",
]);
export type PeerRefusal = typeof PeerRefusal.Type;

/** The only providers whose turns can be cut off from everything a peer must not reach. */
export const ISOLATED_DRIVERS: ReadonlySet<string> = new Set(["claudeAgent", "codex"]);

export interface PeerAdmissionReads<E, R> {
  readonly thread: (threadId: ThreadId) => Effect.Effect<
    | (PeerVisibilityRecords & {
        readonly thread: Pick<OrchestrationV2AppThread, "modelSelection" | "runtimeMode">;
      })
    | null,
    E,
    R
  >;
  readonly driver: (instanceId: ProviderInstanceId) => Effect.Effect<string, E, R>;
}

/** Why this thread takes no message from a peer now, or undefined when it does. */
export const peerRefusal = Effect.fn("peerAdmission.peerRefusal")(function* <E, R>(
  state: PeerMessageState,
  message: Pick<QueuedPeerMessage, "kind" | "threadId"> & {
    readonly owner: Pick<PeerMessageOwner, "peerId" | "grantId">;
  },
  reads: PeerAdmissionReads<E, R>,
): Effect.fn.Return<PeerRefusal | undefined, never, R> {
  const records = Option.getOrNull(yield* reads.thread(message.threadId).pipe(Effect.option));
  if (records === null) return "hidden";
  const { thread } = records;
  if (!(yield* isPeerReadable(message.threadId, reads.thread))) return "hidden";
  const driver = yield* reads.driver(thread.modelSelection.instanceId).pipe(Effect.option);
  const now = yield* DateTime.now;
  const grant =
    message.kind === "message"
      ? currentGrant(state.inbound, message.owner, now)
      : currentGrant(state.outbound, message.owner, now);
  if (grant === undefined) return "hidden";
  if (Option.isNone(driver) || !ISOLATED_DRIVERS.has(driver.value)) return "provider";
  // A read continuation always runs under isolation even on a full-access thread.
  if (
    "allowFullAccess" in grant &&
    !grant.allowFullAccess &&
    thread.runtimeMode !== "approval-required"
  )
    return "mode";
  return undefined;
});
