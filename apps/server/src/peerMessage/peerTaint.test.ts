import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  ProviderThreadId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
} from "@t3tools/contracts/orchestrationV2";
import { PeerId } from "@t3tools/contracts/peerMessage";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import { mayStartPeerTurn } from "./peerTurnStart.ts";
import * as ServerConfig from "../config.ts";
import * as EffectOutbox from "../orchestration-v2/EffectOutbox.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import {
  makeMessage,
  makeProviderThread,
  makeRun,
  makeThread,
  makeTurnItem,
  messageUpdatedEvent,
  providerThreadUpdatedEvent,
  runEvent,
  TEST_PROVIDER_DRIVER,
  TEST_PROVIDER_INSTANCE_ID,
  threadCreatedEvent,
  turnItemUpdatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import { makePersistenceLayers } from "../../testkit/PersistenceLayers.ts";
import * as PeerMessageStore from "./PeerMessageStore.ts";
import { activeTaint, isHiddenFromPeers, isPeerRun, withUnrecordedRuns } from "./peerTaint.ts";

const layerTest = Layer.suspend(() =>
  makePersistenceLayers().layerAll.pipe(
    Layer.provideMerge(PeerMessageStore.layer),
    Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-peer-taint-test-" })),
    Layer.provideMerge(NodeServices.layer),
  ),
);

const threadId = ThreadId.make("thread");
const now = DateTime.makeUnsafe("2026-12-29T10:00:00Z");
const at = (minutes: number) => DateTime.add(now, { minutes });
const owner = { peerId: PeerId.make("n"), label: "Nathaniel's agent", hopCount: 0 };
const peerSender = {
  createdBy: "agent",
  linkedSender: {
    environmentId: EnvironmentId.make("peer-owner:n"),
    threadId: ThreadId.make("peer-message:n:x"),
    title: owner.label,
    peerOwner: owner,
  },
} satisfies Partial<OrchestrationV2ConversationMessage>;

const setUp = Effect.gen(function* () {
  const sink = yield* EventSink.EventSinkV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const store = yield* PeerMessageStore.PeerMessageStore;
  let count = 0;
  const id = (name: string) => `${name}-${(count += 1)}`;
  const write = (...events: ReadonlyArray<OrchestrationV2DomainEvent>) => sink.write({ events });
  const start = (
    name: string,
    minute: number,
    message: Partial<OrchestrationV2ConversationMessage> = {},
    run: Partial<OrchestrationV2Run> = {},
  ) => {
    const made = makeRun(threadId, RunId.make(name), at(minute), {
      ordinal: minute,
      status: "starting",
      ...run,
    });
    return write(
      runEvent(id("run"), "run.created", made),
      messageUpdatedEvent(
        id("message"),
        makeMessage(threadId, made.userMessageId, at(minute), {
          role: "user",
          runId: made.id,
          ...message,
        }),
      ),
    ).pipe(Effect.as(made));
  };
  const end = (run: OrchestrationV2Run, status: OrchestrationV2Run["status"]) =>
    write(
      runEvent(id("end"), "run.updated", { ...run, status, completedAt: at(run.ordinal) }),
    ).pipe(
      Effect.andThen(projections.getThreadRecords(threadId, ["runs"])),
      Effect.map(({ runs }) => runs.find((each) => each.id === run.id)?.status),
    );
  const say = (name: string, runId: RunId | null) => {
    const item = makeTurnItem(threadId, TurnItemId.make(name), now, {
      type: "assistant_message",
      messageId: MessageId.make(`message:${name}`),
      text: name,
      streaming: false,
      runId,
    });
    return write(turnItemUpdatedEvent(id("item"), item)).pipe(
      Effect.andThen(store.get),
      Effect.map((state) => isHiddenFromPeers(state, { item, sourceThreadId: threadId })),
    );
  };
  const session = (tasks: number) =>
    write(
      providerThreadUpdatedEvent(
        id("session"),
        makeProviderThread(threadId, ProviderThreadId.make("session"), now, {
          nativeThreadRef: { driver: TEST_PROVIDER_DRIVER, nativeId: "native", strength: "strong" },
          pendingBackgroundTasks: Array.from({ length: tasks }, (_, index) => ({
            kind: "command" as const,
            taskId: `task-${index}`,
            taskType: "local_bash",
            description: "work",
          })),
        }),
      ),
    ).pipe(
      Effect.andThen(projections.getThreadRecords(threadId, ["providerThreads"])),
      Effect.map(({ providerThreads }) => providerThreads[0]?.nativeThreadRef?.strength),
    );
  yield* write(threadCreatedEvent("created", makeThread(threadId, now)));
  return {
    store,
    start,
    end,
    say,
    session,
    tainted: Effect.map(store.get, (state) => activeTaint(state, threadId)),
  };
});

it.effect("follows a peer's text through the thread until the owner takes over", () =>
  Effect.gen(function* () {
    const { store, start, end, say, session, tainted } = yield* setUp;
    const before = yield* start("before", 1);
    assert.isFalse(yield* say("before", before.id));
    yield* end(before, "completed");
    assert.equal(yield* session(0), "strong");
    assert.isNull(yield* tainted);

    const peer = yield* start("peer", 2, peerSender);
    assert.deepInclude(yield* tainted, owner);
    assert.isTrue(yield* say("answer", peer.id));
    assert.isTrue(yield* say("stray", null));
    assert.equal(yield* session(1), "weak");
    yield* end(peer, "completed");

    // The session's background work is unfinished, so the owner's turn still shares it.
    const shared = yield* start("shared", 3);
    assert.isTrue(yield* say("shared", shared.id));
    yield* end(shared, "completed");
    assert.equal(yield* session(0), "weak");

    const wake = yield* start("wake", 4, { createdBy: "agent", creationSource: "provider" });
    assert.isTrue(yield* say("wake", wake.id));
    yield* end(wake, "completed");
    const resumed = yield* start("resumed", 5, {}, { manualContinuationOfRunId: wake.id });
    assert.isTrue(yield* say("resumed", resumed.id));
    yield* end(resumed, "completed");

    const mine = yield* start("mine", 6);
    assert.isNull(yield* tainted);
    assert.isFalse(yield* say("mine", mine.id));
    assert.equal(yield* session(0), "strong");
    // What was written while a peer's text was there stays hidden.
    assert.isTrue(yield* say("answer", peer.id));
    assert.isTrue(yield* say("stray", null));
    const reopened = yield* (yield* PeerMessageStore.make).get;
    assert.deepEqual(reopened, yield* store.get);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("never leaves a peer's run for stock T3 to resume", () =>
  Effect.gen(function* () {
    const { start, end } = yield* setUp;
    for (const [index, [given, stored]] of (
      [
        ["failed", "cancelled"],
        ["interrupted", "cancelled"],
        ["cancelled", "cancelled"],
        ["completed", "completed"],
        ["rolled_back", "rolled_back"],
      ] as const
    ).entries()) {
      const run = yield* start(`peer-${given}`, index + 1, peerSender);
      assert.equal(yield* end(run, given), stored);
    }
    const mine = yield* start("mine", 9);
    assert.equal(yield* end(mine, "failed"), "failed");
  }).pipe(Effect.provide(layerTest)),
);

it.effect("saves no restart continuation for a run that held a peer's text", () =>
  Effect.gen(function* () {
    const { start } = yield* setUp;
    const sink = yield* EventSink.EventSinkV2;
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    const saved = Effect.fnUntraced(function* (run: OrchestrationV2Run) {
      const effect = (path: string) => ({
        id: `continue:${path}:${run.id}`,
        commandId: CommandId.make(`command:${path}:${run.id}`),
        threadId,
        request: { type: "provider-runtime.continue" as const, sourceRunId: run.id },
      });
      const event = (path: string) =>
        runEvent(`continue-${path}-${run.id}`, "run.updated", { ...run, status: "running" });
      yield* sink.writeWithEffects({ events: [event("write")], effects: [effect("write")] });
      const command = effect("command");
      yield* sink.commitCommand({
        commandId: command.commandId,
        threadId,
        commandType: "run.interrupt",
        acceptedAt: now,
        events: [event("command")],
        effects: [command],
      });
      return yield* Effect.forEach(["write", "command"], (path) =>
        outbox.get(effect(path).id).pipe(Effect.map(Option.isSome)),
      );
    });
    assert.deepEqual(yield* saved(yield* start("mine", 1)), [true, true]);
    assert.deepEqual(yield* saved(yield* start("peer", 2, peerSender)), [false, false]);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("counts a queued run only once it starts", () =>
  Effect.gen(function* () {
    const { store, start, end, tainted } = yield* setUp;
    const peer = yield* start("peer", 1, peerSender);
    const queued = yield* start("queued", 2, {}, { status: "queued" });
    assert.isNotNull(yield* tainted);
    yield* end(peer, "completed");
    yield* end(queued, "starting");
    assert.isNull(yield* tainted);
    assert.isTrue(isPeerRun(yield* store.get, peer));
    assert.isFalse(isPeerRun(yield* store.get, queued));
  }).pipe(Effect.provide(layerTest)),
);

it.effect("keeps taint while a version switch is unproven", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const { store, start, end, tainted } = yield* setUp;
    yield* end(yield* start("peer", 1, peerSender), "completed");
    yield* fs.writeFileString(store.holdPath, "");
    yield* end(yield* start("held", 2), "completed");
    assert.isNotNull(yield* tainted);
    yield* fs.remove(store.holdPath);
    yield* start("mine", 3);
    assert.isNull(yield* tainted);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("refuses a peer's message when it cannot be recorded", () =>
  Effect.gen(function* () {
    const { start } = yield* setUp;
    yield* start("mine", 1);
    assert.equal((yield* Effect.exit(start("peer", 2, peerSender)))._tag, "Failure");
  }).pipe(
    Effect.provide(
      Layer.suspend(() =>
        makePersistenceLayers().layerAll.pipe(Layer.provideMerge(NodeServices.layer)),
      ),
    ),
  ),
);

it("treats an unrecorded run on a tainted thread as made without peer support", () => {
  const run = (name: string, minute: number, status: OrchestrationV2Run["status"] = "completed") =>
    makeRun(threadId, RunId.make(name), at(minute), { status });
  const state: PeerMessageStore.PeerMessageState = {
    version: 1,
    revision: 0,
    invites: [],
    inbound: [],
    outbound: [],
    queue: [],
    quarantined: [],
    threads: {
      [threadId]: {
        active: { ...owner, since: at(5) },
        runIds: [RunId.make("peer")],
        peerRunIds: [RunId.make("peer")],
        itemIds: [],
        releasedItemIds: [],
      },
    },
  };
  const next = withUnrecordedRuns(state, threadId, [
    run("old", 1),
    run("peer", 5),
    run("stock", 6),
    run("waiting", 7, "queued"),
  ]);
  assert.deepEqual(
    next.threads[threadId]?.runIds,
    ["peer", "stock"].map((id) => RunId.make(id)),
  );
  assert.strictEqual(withUnrecordedRuns(next, threadId, [run("stock", 6)]), next);
  assert.strictEqual(withUnrecordedRuns(state, ThreadId.make("other"), [run("x", 6)]), state);
});

it.effect("the actual session must still be covered when a peer prompt reaches its adapter", () =>
  Effect.gen(function* () {
    const { store, start } = yield* setUp;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const run = yield* start("pending", 1, peerSender);
    const grant = {
      peerId: owner.peerId,
      label: owner.label,
      environmentId: EnvironmentId.make("theirs"),
      allowFullAccess: true,
      createdAt: now,
      tokenHash: "a".repeat(64),
    };
    const setGrants = (inbound: ReadonlyArray<PeerMessageStore.PeerInboundGrant>) =>
      store.modify((state) => [undefined, { ...state, inbound }]);
    const input = {
      run,
      store,
      owner,
      isolation: { fullAccess: true, deniedPaths: [] },
      thread: (id: ThreadId) => projections.getThreadRecords(id, ["contextTransfers"]),
    };
    const check = mayStartPeerTurn(input, TEST_PROVIDER_INSTANCE_ID, "codex");
    yield* setGrants([grant]);
    assert.isTrue(yield* check);
    assert.isFalse(yield* mayStartPeerTurn(input, TEST_PROVIDER_INSTANCE_ID, "copilot"));
    assert.isFalse(
      yield* mayStartPeerTurn(
        { ...input, isolation: undefined },
        TEST_PROVIDER_INSTANCE_ID,
        "codex",
      ),
    );
    yield* setGrants([{ ...grant, allowFullAccess: false }]);
    assert.isFalse(yield* check);
    yield* setGrants([{ ...grant, expiresAt: yield* DateTime.now }]);
    assert.isFalse(yield* check);
    yield* setGrants([{ ...grant, grantId: PeerId.make("new") }]);
    assert.isFalse(yield* check);
    yield* setGrants([grant]);
    assert.isFalse(
      yield* mayStartPeerTurn(
        {
          ...input,
          thread: (id) => input.thread(id).pipe(Effect.tap(() => setGrants([]))),
        },
        TEST_PROVIDER_INSTANCE_ID,
        "codex",
      ),
    );
    yield* setGrants([grant]);
    const sink = yield* EventSink.EventSinkV2;
    const closed = makeThread(threadId, now, { settledAt: at(2), settledOverride: "settled" });
    const reopened = makeThread(threadId, now, { settledOverride: "active" });
    yield* sink.write({
      events: [
        { ...threadCreatedEvent("close", closed), type: "thread.settled", payload: closed },
        { ...threadCreatedEvent("reopen", reopened), type: "thread.unsettled", payload: reopened },
      ],
    });
    assert.isFalse(yield* check);
  }).pipe(Effect.provide(layerTest)),
);
