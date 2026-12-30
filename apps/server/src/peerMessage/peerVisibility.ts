import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  isDelegatedAppThread,
  isListedThreadLineage,
  type OrchestrationV2AppThread,
  type OrchestrationV2ContextTransfer,
} from "@t3tools/contracts/orchestrationV2";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

export interface PeerVisibilityRecords {
  readonly thread: Pick<
    OrchestrationV2AppThread,
    | "id"
    | "deletedAt"
    | "archivedAt"
    | "settledAt"
    | "settledOverride"
    | "lineage"
    | "delegatedFrom"
    | "forkedFrom"
    | "movedFrom"
    | "historyOrigin"
  >;
  readonly contextTransfers: ReadonlyArray<
    Pick<OrchestrationV2ContextTransfer, "type" | "sourceThreadId" | "targetThreadId">
  >;
}

const isOpenHere = ({ thread }: PeerVisibilityRecords) =>
  thread.deletedAt === null &&
  thread.archivedAt === null &&
  thread.settledAt === null &&
  thread.settledOverride !== "settled" &&
  // A move or import copies text from threads whose state here is unknown.
  thread.movedFrom == null &&
  thread.historyOrigin !== "v1_import";

/** Every thread whose conversation this one may carry, or undefined when one has no known thread. */
const contextSources = ({
  thread,
  contextTransfers,
}: PeerVisibilityRecords): ReadonlyArray<ThreadId> | undefined => {
  const sources = new Set<ThreadId>();
  const { parentThreadId, sideChatContextThreadId } = thread.lineage;
  if (thread.forkedFrom?.type === "run") sources.add(thread.forkedFrom.threadId);
  else if (thread.forkedFrom != null && parentThreadId === null) return undefined;
  if (parentThreadId !== null) sources.add(parentThreadId);
  if (sideChatContextThreadId !== undefined) sources.add(sideChatContextThreadId);
  for (const transfer of contextTransfers) {
    if (
      transfer.targetThreadId === thread.id &&
      (transfer.type === "fork" || transfer.type === "merge_back")
    ) {
      sources.add(transfer.sourceThreadId);
    }
  }
  return [...sources];
};

/**
 * Whether another person's agent may read this thread: a listed thread that is not settled,
 * archived or deleted, and whose history came only from threads that are not either. Anything
 * missing or unreadable hides it.
 */
export const isPeerReadable = Effect.fn("peerVisibility.isPeerReadable")(function* <E, R>(
  threadId: ThreadId,
  load: (threadId: ThreadId) => Effect.Effect<PeerVisibilityRecords | null, E, R>,
) {
  // A merge-back source is a fork of its target, so these edges can loop.
  const seen = new Set<ThreadId>([threadId]);
  const pending: Array<ThreadId> = [threadId];
  for (let next = pending.pop(); next !== undefined; next = pending.pop()) {
    const records = Option.getOrNull(yield* load(next).pipe(Effect.option));
    if (records === null || !isOpenHere(records)) return false;
    if (
      next === threadId &&
      (!isListedThreadLineage(records.thread.lineage) || isDelegatedAppThread(records.thread))
    ) {
      return false;
    }
    const sources = contextSources(records);
    if (sources === undefined) return false;
    for (const source of sources) {
      if (seen.has(source)) continue;
      seen.add(source);
      pending.push(source);
    }
  }
  return true;
});
