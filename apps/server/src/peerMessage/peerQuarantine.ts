import { CommandId, EventId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";
import type { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import { PeerMessageStore, type PeerMessageState } from "./PeerMessageStore.ts";

export const taintedThreadIds = (state: PeerMessageState) =>
  (Object.entries(state.threads) as Array<[ThreadId, PeerMessageState["threads"][ThreadId]]>)
    .filter(([, { active }]) => active !== null)
    .map(([threadId]) => threadId);

const recordOf = (state: PeerMessageState, threadId: ThreadId) =>
  state.quarantined.find((each) => each.threadId === threadId);

const without = (state: PeerMessageState, threadId: ThreadId): PeerMessageState => ({
  ...state,
  quarantined: state.quarantined.filter((each) => each.threadId !== threadId),
});

/**
 * Archives every thread whose session may hold a peer's text, for a build that would run it without
 * isolation. No build starts anything on an archived thread. Only for a stopped server. It writes
 * the archive alone: the command would also end the thread's watches, shares and sessions.
 */
export const quarantineThreads = Effect.fn("peerQuarantine.quarantineThreads")(function* () {
  const store = yield* PeerMessageStore;
  const events = yield* EventSinkV2;
  const projections = yield* ProjectionStoreV2;
  let archived = 0;
  for (const threadId of taintedThreadIds(yield* store.get)) {
    const records = yield* projections
      .getThreadRecords(threadId, [])
      .pipe(Effect.catchTags({ ProjectionStoreThreadNotFoundError: () => Effect.succeed(null) }));
    if (records === null) continue;
    const { thread } = records;
    if (thread.archivedAt !== null || thread.deletedAt !== null) continue;
    const archivedAt = yield* DateTime.now;
    const id = `peer-quarantine:${threadId}:${DateTime.toEpochMillis(archivedAt)}`;
    // Recorded first: a record of a thread that is not archived is dropped, but an archived thread
    // without one would stay archived.
    yield* store.modify((state) => [
      undefined,
      {
        ...without(state, threadId),
        quarantined: [...without(state, threadId).quarantined, { threadId, archivedAt }],
      },
    ]);
    yield* events.write({
      commandId: CommandId.make(`command:${id}`),
      events: [
        {
          id: EventId.make(`event:${id}`),
          type: "thread.archived",
          threadId,
          providerInstanceId: thread.providerInstanceId,
          occurredAt: archivedAt,
          payload: { ...thread, archivedAt },
        },
      ],
    });
    archived += 1;
  }
  return archived;
});

/** Unarchives what `quarantineThreads` archived, unless its owner archived or opened it since. */
export const releaseQuarantine = Effect.fn("peerQuarantine.releaseQuarantine")(function* (
  threads: Pick<ThreadManagementService["Service"], "dispatch" | "getThreadShell">,
) {
  const store = yield* PeerMessageStore;
  for (const { threadId, archivedAt } of (yield* store.get).quarantined) {
    const shell = yield* threads.getThreadShell(threadId);
    if (
      shell !== null &&
      shell.deletedAt === null &&
      shell.archivedAt !== null &&
      DateTime.Equivalence(shell.archivedAt, archivedAt)
    ) {
      yield* threads.dispatch({
        type: "thread.unarchive",
        commandId: CommandId.make(
          `command:peer-release:${threadId}:${DateTime.toEpochMillis(archivedAt)}`,
        ),
        threadId,
      });
    }
    yield* store.modify((state) => [
      undefined,
      recordOf(state, threadId) === undefined ? state : without(state, threadId),
    ]);
  }
});
