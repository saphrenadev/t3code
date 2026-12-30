import { type MessageId, type RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2DomainEvent,
  OrchestrationV2ProjectedTurnItem,
  OrchestrationV2Run,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import type { PeerMessageOwner } from "@t3tools/contracts/peerMessage";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import type {
  PeerMessageState,
  PeerMessageStoreShape,
  PeerThreadTaint,
} from "./PeerMessageStore.ts";
import { isPeerReadable, type PeerVisibilityRecords } from "./peerVisibility.ts";

const UNTAINTED: PeerThreadTaint = {
  active: null,
  runIds: [],
  peerRunIds: [],
  itemIds: [],
  releasedItemIds: [],
};

const threadTaint = (state: PeerMessageState, threadId: ThreadId): PeerThreadTaint | undefined =>
  Object.hasOwn(state.threads, threadId) ? state.threads[threadId] : undefined;

/** Whose text the thread's session may still hold. */
export const activeTaint = (state: PeerMessageState, threadId: ThreadId) =>
  threadTaint(state, threadId)?.active ?? null;

export const isPeerRun = (
  state: PeerMessageState,
  run: Pick<OrchestrationV2Run, "id" | "threadId">,
) => threadTaint(state, run.threadId)?.peerRunIds.includes(run.id) ?? false;

/** Whether a peer's text was in the run's session, whoever asked for the run. */
export const isTaintedRun = (
  state: PeerMessageState,
  run: Pick<OrchestrationV2Run, "id" | "threadId">,
) => threadTaint(state, run.threadId)?.runIds.includes(run.id) ?? false;

/** Whether an item was written with a peer's text in its session, by its thread or by a source. */
export const isHiddenFromPeers = (
  state: PeerMessageState,
  { item, sourceThreadId }: Pick<OrchestrationV2ProjectedTurnItem, "item" | "sourceThreadId">,
) =>
  [item.threadId, sourceThreadId].some((threadId) => {
    const taint = threadTaint(state, threadId);
    return (
      taint !== undefined &&
      !taint.releasedItemIds.includes(item.id) &&
      (taint.itemIds.includes(item.id) ||
        (item.runId !== null && taint.runIds.includes(item.runId)))
    );
  });

const withThread = (
  state: PeerMessageState,
  threadId: ThreadId,
  taint: PeerThreadTaint,
): PeerMessageState => ({ ...state, threads: { ...state.threads, [threadId]: taint } });

const include = <Id>(ids: ReadonlyArray<Id>, id: Id) => (ids.includes(id) ? ids : [...ids, id]);

const STARTED = new Set<OrchestrationV2Run["status"]>([
  "preparing",
  "starting",
  "running",
  "waiting",
]);

/** A turn the person at this machine asked for, not one that continues or reports other work. */
const isOwnersTurn = (
  run: OrchestrationV2Run,
  message: OrchestrationV2ConversationMessage | undefined,
) =>
  message?.role === "user" &&
  message.createdBy === "user" &&
  message.linkedSender === undefined &&
  message.senderThreadId === undefined &&
  message.scheduledTaskId === undefined &&
  message.notification === undefined &&
  message.delegatedCompletion === undefined &&
  message.idleCompaction === undefined &&
  run.restartContinuationOfRunId === undefined &&
  run.manualContinuationOfRunId === undefined &&
  run.usageLimitContinuationOfRunId === undefined;

/** Replies and plans, which a peer could otherwise read. Tool items are never shown to one. */
const isReply = (item: OrchestrationV2TurnItem) =>
  item.type === "assistant_message" ||
  item.type === "user_message" ||
  item.type === "proposed_plan";

export interface PeerTaintReads<E, R> {
  readonly thread: (threadId: ThreadId) => Effect.Effect<PeerVisibilityRecords | null, E, R>;
  readonly message: (
    threadId: ThreadId,
    messageId: MessageId,
  ) => Effect.Effect<OrchestrationV2ConversationMessage | undefined, E, R>;
  /** Whether another run or native background work on the thread is unfinished. */
  readonly hasOtherWork: (threadId: ThreadId, runId: RunId) => Effect.Effect<boolean, E, R>;
}

/** Catch a close followed by a reopen between delivery attempts. The projection still
 * shows the previous state, so hide the closing thread throughout every history walk. */
const withdrawClosed = Effect.fnUntraced(function* <E, R>(
  store: PeerMessageStoreShape,
  snapshot: PeerMessageState,
  closed: ReadonlySet<ThreadId>,
  reads: PeerTaintReads<E, R>,
) {
  const candidates = new Set(snapshot.queue.map((message) => message.threadId));
  for (const [id, { active }] of Object.entries(snapshot.threads)) {
    if (active !== null && active.withdrawn !== true) candidates.add(ThreadId.make(id));
  }
  const hidden = new Set<ThreadId>();
  for (const id of candidates) {
    const readable = yield* isPeerReadable(id, (source) =>
      closed.has(source) ? Effect.succeed(null) : reads.thread(source),
    );
    if (!readable) hidden.add(id);
  }
  if (hidden.size === 0) return;
  yield* store.modify((state) => {
    const threads = { ...state.threads };
    for (const id of hidden) {
      const taint = threadTaint(state, id);
      if (taint?.active != null)
        threads[id] = { ...taint, active: { ...taint.active, withdrawn: true } };
    }
    return [
      undefined,
      {
        ...state,
        threads,
        queue: state.queue.filter((message) => !hidden.has(message.threadId)),
      },
    ];
  });
});

/** Whether `guardPeerEvents` could record or change anything for these events. */
export const needsPeerGuard = Effect.fnUntraced(function* (
  store: PeerMessageStoreShape,
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
) {
  const fromPeer = events.some(
    (event) =>
      event.type === "message.updated" && event.payload.linkedSender?.peerOwner !== undefined,
  );
  const loaded = yield* store.get.pipe(Effect.option);
  if (fromPeer || Option.isNone(loaded)) return fromPeer;
  const { queue, threads } = loaded.value;
  const withdrawable =
    queue.length > 0 || Object.values(threads).some(({ active }) => active !== null);
  return events.some(
    (event) =>
      Object.hasOwn(threads, event.threadId) ||
      (withdrawable &&
        (event.type === "thread.settled" ||
          event.type === "thread.archived" ||
          event.type === "thread.deleted")),
  );
});

/**
 * Records which runs have a peer's text in their session, before the events that start them are
 * saved, and rewrites the fields stock T3 would act on after a crash: a peer's run never ends
 * `failed` or `interrupted`, and its session is not one to continue. Runs inside the save's
 * transaction; a save that then fails leaves only extra taint.
 */
export const guardPeerEvents = Effect.fnUntraced(function* <E, R>(
  store: PeerMessageStoreShape,
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
  reads: PeerTaintReads<E, R>,
) {
  const messages = new Map(
    events.flatMap((event) =>
      event.type === "message.updated" ? [[event.payload.id, event.payload] as const] : [],
    ),
  );
  const fromPeer = [...messages.values()].some(
    (message) => message.linkedSender?.peerOwner !== undefined,
  );
  const loaded = yield* store.get.pipe(Effect.option);
  if (Option.isNone(loaded)) {
    // Nothing may run a peer's message without a record of it.
    if (fromPeer) yield* store.get;
    return events;
  }
  const closed = new Set(
    events.flatMap((event) =>
      event.type === "thread.settled" ||
      event.type === "thread.archived" ||
      event.type === "thread.deleted"
        ? [event.threadId]
        : [],
    ),
  );
  if (closed.size > 0) yield* withdrawClosed(store, loaded.value, closed, reads);
  if (!fromPeer && !events.some((event) => threadTaint(loaded.value, event.threadId)))
    return events;

  const cleared = new Set<ThreadId>();
  const change = (threadId: ThreadId, update: (taint: PeerThreadTaint) => PeerThreadTaint) =>
    store.modify((state) => {
      const taint = threadTaint(state, threadId) ?? UNTAINTED;
      const next = update(taint);
      return [undefined, next === taint ? state : withThread(state, threadId, next)];
    });
  const taintRun = (run: OrchestrationV2Run, owner?: PeerMessageOwner) =>
    change(run.threadId, (taint) => ({
      ...taint,
      active:
        owner === undefined
          ? taint.active
          : { ...owner, since: taint.active?.since ?? run.requestedAt },
      runIds: include(taint.runIds, run.id),
      peerRunIds: owner === undefined ? taint.peerRunIds : include(taint.peerRunIds, run.id),
    }));

  const onRun = Effect.fnUntraced(function* (run: OrchestrationV2Run) {
    if (!STARTED.has(run.status)) return;
    const taint = threadTaint(yield* store.get, run.threadId);
    if (taint?.runIds.includes(run.id)) return;
    const message =
      messages.get(run.userMessageId) ?? (yield* reads.message(run.threadId, run.userMessageId));
    const owner = message?.linkedSender?.peerOwner;
    if (owner !== undefined) return yield* taintRun(run, owner);
    if (taint?.active == null) return;
    if (
      isOwnersTurn(run, message) &&
      !(yield* store.onHold) &&
      !(yield* reads.hasOtherWork(run.threadId, run.id))
    ) {
      cleared.add(run.threadId);
      return yield* change(run.threadId, (current) => ({ ...current, active: null }));
    }
    yield* taintRun(run);
  });

  for (const event of events) {
    if (event.type === "run.created" || event.type === "run.updated") {
      yield* onRun(event.payload);
    } else if (event.type === "turn-item.updated" && isReply(event.payload)) {
      const item = event.payload;
      const taint = threadTaint(yield* store.get, item.threadId);
      if (
        taint?.active != null &&
        !taint.itemIds.includes(item.id) &&
        (item.runId === null || !taint.runIds.includes(item.runId))
      ) {
        yield* change(item.threadId, (current) => ({
          ...current,
          itemIds: include(current.itemIds, item.id),
        }));
      }
    }
  }

  const state = yield* store.get;
  return events.map((event): OrchestrationV2DomainEvent => {
    if (
      event.type === "run.updated" &&
      (event.payload.status === "failed" || event.payload.status === "interrupted") &&
      isPeerRun(state, event.payload)
    ) {
      // A cancelled run that never started counts as one that never ran, which hides its failure
      // from the queue.
      const startedAt = event.payload.startedAt ?? event.payload.completedAt;
      return { ...event, payload: { ...event.payload, status: "cancelled", startedAt } };
    }
    if (event.type === "provider-thread.updated" && event.payload.nativeThreadRef !== null) {
      const { nativeThreadRef } = event.payload;
      const strength =
        activeTaint(state, event.threadId) !== null && nativeThreadRef.strength === "strong"
          ? ("weak" as const)
          : cleared.has(event.threadId) && nativeThreadRef.strength === "weak"
            ? ("strong" as const)
            : undefined;
      if (strength !== undefined) {
        return {
          ...event,
          payload: { ...event.payload, nativeThreadRef: { ...nativeThreadRef, strength } },
        };
      }
    }
    return event;
  });
});

/**
 * Runs that a build without peer support made on a thread it did not know held a peer's text.
 * Every run this build starts there is recorded or ends the taint, so any other one is stock's.
 */
export const withUnrecordedRuns = (
  state: PeerMessageState,
  threadId: ThreadId,
  runs: ReadonlyArray<Pick<OrchestrationV2Run, "id" | "status" | "requestedAt" | "startedAt">>,
): PeerMessageState => {
  const taint = threadTaint(state, threadId);
  if (taint?.active == null) return state;
  const { since } = taint.active;
  const unrecorded = runs.filter(
    (run) =>
      run.status !== "queued" &&
      !taint.runIds.includes(run.id) &&
      DateTime.isGreaterThanOrEqualTo(run.startedAt ?? run.requestedAt, since),
  );
  return unrecorded.length === 0
    ? state
    : withThread(state, threadId, {
        ...taint,
        runIds: [...taint.runIds, ...unrecorded.map((run) => run.id)],
      });
};
