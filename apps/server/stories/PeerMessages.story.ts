import { assert, describe, it } from "@effect/vitest";
import { EnvironmentId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { PeerId } from "@t3tools/contracts/peerMessage";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import type { PeerInbox } from "../src/peerMessage/PeerInbox.ts";
import { type PeerInboundGrant, PeerMessageStore } from "../src/peerMessage/PeerMessageStore.ts";
import { Provider, Story, Thread } from "../testkit/story/Story.ts";

type Inbox = PeerInbox["Service"];
const ASKS = { runtimeMode: "approval-required" } as const;

/** Someone else's paired environment, as the person here named it. */
const pairedPeer = (label = "Nathaniel", allowFullAccess = false) => {
  let token = "";
  const as =
    <E>(use: (inbox: Inbox, grant: PeerInboundGrant) => Effect.Effect<void, E>) =>
    (inbox: Inbox) =>
      inbox
        .authenticate(token)
        .pipe(Effect.flatMap((grant) => use(inbox, Option.getOrThrow(grant))));
  const send = (threadId: ThreadId, id: string, text: string) =>
    as((inbox, grant) =>
      inbox
        .receive(grant, {
          threadId,
          text,
          messageId: MessageId.make(id),
          hopCount: 0,
          replyThreadId: ThreadId.make("thread:theirs"),
        })
        .pipe(
          Effect.tap(({ receipt }) => Effect.sync(() => assert.strictEqual(receipt, "queued"))),
          Effect.andThen(inbox.deliver),
        ),
    );
  return {
    pair: Story.peer("pairs", (inbox) =>
      Effect.gen(function* () {
        const { code } = yield* inbox.invite({ label, allowFullAccess });
        const environmentId = EnvironmentId.make("env-theirs");
        token = (yield* inbox.pair({ code, environmentId })).token;
        // The code works once.
        const again = yield* inbox.pair({ code, environmentId }).pipe(Effect.flip);
        assert.strictEqual(again._tag, "PeerPairingError");
      }),
    ),
    send: (threadId: ThreadId, id: string, text: string) =>
      Story.peer(`sends ${id}`, send(threadId, id, text)),
    refused: (threadId: ThreadId, reason: string) =>
      Story.peer(
        `is refused with ${reason}`,
        as((inbox, grant) =>
          inbox
            .receive(grant, { threadId, text: "hi", messageId: MessageId.make("no"), hopCount: 0 })
            .pipe(
              Effect.flip,
              Effect.map((error) =>
                assert.strictEqual("reason" in error ? error.reason : error._tag, reason),
              ),
            ),
        ),
      ),
    sees: (threads: ReadonlyArray<readonly [ThreadId, boolean]>) =>
      Story.peer(
        "lists threads",
        as((inbox, grant) =>
          inbox.listThreads(grant, { limit: 50 }).pipe(
            Effect.map((page) =>
              assert.sameDeepMembers(
                page.threads.map((thread) => [thread.threadId, thread.messageable]),
                threads.map((thread) => [...thread]),
              ),
            ),
          ),
        ),
      ),
    reads: (threadId: ThreadId, expected: ReadonlyArray<string> | "not_found") =>
      Story.peer(
        "reads a thread",
        as((inbox, grant) =>
          inbox.readThread(grant, { threadId, limit: 50 }).pipe(
            Effect.map(({ items }): unknown => items.map(({ text }) => text)),
            Effect.catchTags({ PeerRequestRefusedError: ({ reason }) => Effect.succeed(reason) }),
            Effect.map((seen) => assert.deepStrictEqual(seen, expected)),
          ),
        ),
      ),
    as: <E>(
      summary: string,
      use: (inbox: Inbox, grant: PeerInboundGrant) => Effect.Effect<void, E>,
    ) => Story.peer(summary, as(use)),
  };
};

const deliver = Story.peer("messages are delivered", (inbox) => inbox.deliver);
const delivered = (text: string) =>
  new RegExp(
    `^\\[T3 Code: Nathaniel's agent sent [^]*\\]\n\n\\[From Nathaniel\\]\n\n${RegExp.escape(text)}$`,
  );
const running = (threadId: ThreadId, prompt: string) => [
  Story.when(Thread.send(threadId, prompt)),
  ...Story.turnStarts(threadId, prompt),
];
const settledTurn = (threadId: ThreadId, prompt: string, reply: string) => [
  ...running(threadId, prompt),
  Story.emit(Provider.assistantMessage(threadId, reply)),
  Story.emit(Provider.turnCompleted(threadId)),
];

describe("Spec: Peer Messages", () => {
  it.effect("runs a peer's message as a turn, and hides what it wrote from the peer", () => {
    const story = Story.make({ name: "peer-delivery" });
    const peer = pairedPeer();
    const t1 = Thread.ref("peer-delivery");
    return story(
      peer.pair,
      Story.when(Thread.create(t1, ASKS)),
      ...settledTurn(t1, "my question", "my answer"),
      peer.send(t1, "one", "How far along is it?"),
      Story.turnStarts(t1, delivered("How far along is it?"), { isolated: true }),
      Story.emit(Provider.assistantMessage(t1, "a secret plan")),
      Story.emit(Provider.turnCompleted(t1)),
      Story.runs(t1, ["completed", "completed"]),
      Story.projection(t1, (p) => {
        const message = p.messages.find((each) => each.linkedSender !== undefined);
        assert.strictEqual(message?.createdBy, "agent");
        assert.strictEqual(message?.linkedSender?.title, "Nathaniel's agent");
        assert.strictEqual(message?.linkedSender?.peerOwner?.replyThreadId, "thread:theirs");
        assert.strictEqual(p.providerThreads[0]?.nativeThreadRef?.strength, "weak");
      }),
      peer.reads(t1, ["my question", "my answer"]),

      // The owner's next message starts clean, and its reply is theirs to see again.
      Story.when(Thread.send(t1, "carry on")),
      Story.turnStarts(t1, "carry on", { isolated: false }),
      Story.emit(Provider.assistantMessage(t1, "carrying on")),
      Story.emit(Provider.turnCompleted(t1)),
      peer.reads(t1, ["my question", "my answer", "carry on", "carrying on"]),
    );
  });

  it.effect("waits for a busy thread, and delivers a resent message once", () => {
    const story = Story.make({ name: "peer-busy" });
    const peer = pairedPeer();
    const t1 = Thread.ref("peer-busy");
    const resend = peer.as("sends one again", (inbox, grant) =>
      inbox
        .receive(grant, {
          threadId: t1,
          text: "ping",
          messageId: MessageId.make("one"),
          hopCount: 0,
        })
        .pipe(
          Effect.map(({ receipt }) => assert.strictEqual(receipt, "duplicate")),
          Effect.andThen(inbox.deliver),
        ),
    );
    return story(
      peer.pair,
      Story.when(Thread.create(t1, ASKS)),
      ...running(t1, "active"),
      peer.send(t1, "one", "ping"),
      resend,
      Story.runs(t1, ["running"]),
      Story.emit(Provider.turnCompleted(t1)),
      deliver,
      Story.turnStarts(t1, delivered("ping")),
      Story.emit(Provider.turnCompleted(t1)),
      resend,
      Story.runs(t1, ["completed", "completed"]),
    );
  });

  it.effect.each(["settled", "archived", "revoked"] as const)(
    "drops a waiting message once the thread or access is %s",
    (how) => {
      const story = Story.make({ name: `peer-drop-${how}` });
      const peer = pairedPeer();
      const t1 = Thread.ref(`peer-drop-${how}`);
      const t2 = Thread.ref(`peer-drop-${how}-other`);
      return story(
        peer.pair,
        Story.when(Thread.create(t1, ASKS)),
        Story.when(Thread.create(t2, ASKS)),
        ...running(t1, "active"),
        peer.send(t1, "one", "ping"),
        ...(how === "revoked"
          ? [
              peer.as("is revoked", (inbox, grant) =>
                Effect.gen(function* () {
                  assert.isTrue(yield* inbox.revoke(grant.peerId));
                  assert.isFalse(yield* inbox.revoke(PeerId.make("nobody")));
                }),
              ),
              Story.emit(Provider.turnCompleted(t1)),
            ]
          : [
              Story.emit(Provider.turnCompleted(t1)),
              Story.when(how === "settled" ? Thread.settle(t1) : Thread.archive(t1)),
              Story.call(Provider.unloadThread, { threadId: t1 }),
              Story.succeed(Provider.unloadThread),
              peer.sees([[t2, true]]),
              peer.reads(t1, "not_found"),
              peer.refused(t1, "not_found"),
            ]),
        Story.peer("the message is gone before the next delivery attempt", () =>
          Effect.gen(function* () {
            const store = yield* PeerMessageStore;
            assert.isEmpty((yield* store.get).queue);
          }),
        ),
        Story.runs(t1, ["completed"]),
        ...(how === "archived" ? [Story.when(Thread.unarchive(t1))] : []),
        ...(how === "settled" ? [Story.when(Thread.unsettle(t1))] : []),
        deliver,
        Story.runs(t1, ["completed"]),
      );
    },
  );

  const noWaitingMessages = Story.peer("no peer work is left to deliver", () =>
    Effect.gen(function* () {
      const store = yield* PeerMessageStore;
      assert.isEmpty((yield* store.get).queue);
    }),
  );

  it.effect.each(["settled", "archived", "deleted"] as const)(
    "withdraws a waiting turn on an active fork when its source is %s",
    (reason) => {
      const story = Story.make({ name: `peer-ancestor-${reason}` });
      const peer = pairedPeer();
      const parent = Thread.ref(`peer-source-${reason}`);
      const fork = Thread.ref(`peer-child-${reason}`);
      return story(
        peer.pair,
        Story.when(Thread.create(parent, ASKS)),
        ...settledTurn(parent, "initial", "base"),
        Story.when(Thread.fork(parent, fork)),
        Story.when(Thread.send(fork, "keep working")),
        Story.call(Provider.forkThread, { threadId: fork }),
        Story.succeed(Provider.forkThread),
        Story.turnStarts(fork, "keep working"),
        peer.send(fork, "one", "check later"),
        Story.when(
          reason === "settled"
            ? Thread.settle(parent)
            : reason === "archived"
              ? Thread.archive(parent)
              : Thread.delete(parent),
        ),
        Story.call(Provider.unloadThread, { threadId: parent }),
        Story.succeed(Provider.unloadThread),
        noWaitingMessages,
        peer.sees([]),
        peer.reads(fork, "not_found"),
        peer.refused(fork, "not_found"),
        ...(reason === "archived" ? [Story.when(Thread.unarchive(parent))] : []),
        ...(reason === "settled" ? [Story.when(Thread.unsettle(parent))] : []),
        Story.emit(Provider.turnCompleted(fork)),
        deliver,
        Story.runs(fork, ["completed"]),
      );
    },
  );

  it.effect.each(["pending", "consumed"] as const)(
    "protects the parent while a %s merge contains a now private source",
    (status) => {
      const story = Story.make({ name: `peer-merge-${status}` });
      const peer = pairedPeer();
      const parent = Thread.ref("parent");
      const fork = Thread.ref("fork");
      return story(
        peer.pair,
        Story.when(Thread.create(parent, ASKS)),
        ...settledTurn(parent, "plan", "ready"),
        Story.when(Thread.fork(parent, fork)),
        Story.when(Thread.send(fork, "notes")),
        Story.call(Provider.forkThread, { threadId: fork }),
        Story.succeed(Provider.forkThread),
        Story.turnStarts(fork, "notes"),
        Story.emit(Provider.assistantMessage(fork, "PRIVATE_FORK_NOTES")),
        Story.emit(Provider.turnCompleted(fork)),
        Story.when(Thread.mergeBack(fork, parent)),
        ...(status === "consumed"
          ? [
              Story.when(Thread.send(parent, "use those")),
              Story.turnStarts(parent, /PRIVATE_FORK_NOTES[\s\S]*use those/),
              Story.emit(Provider.assistantMessage(parent, "derived from PRIVATE_FORK_NOTES")),
              Story.emit(Provider.turnCompleted(parent)),
            ]
          : []),
        Story.when(Thread.settle(fork)),
        Story.call(Provider.unloadThread, { threadId: fork }),
        Story.succeed(Provider.unloadThread),
        peer.sees([]),
        peer.reads(parent, "not_found"),
        peer.refused(parent, "not_found"),
        Story.when(Thread.unsettle(fork)),
        peer.reads(
          parent,
          status === "consumed"
            ? ["plan", "ready", "use those", "derived from PRIVATE_FORK_NOTES"]
            : ["plan", "ready"],
        ),
      );
    },
  );

  it.effect.each(["mode", "provider"] as const)(
    "rechecks the receiving %s after an ordinary turn while a peer waits",
    (change) => {
      const story = Story.make({
        name: `peer-recheck-${change}`,
        providers: { claude: { driver: "claudeAgent" }, copilot: { driver: "copilot" } },
      });
      const { claude } = story.providers;
      const peer = pairedPeer();
      const thread = Thread.ref(`peer-recheck-${change}`);
      return story(
        peer.pair,
        Story.when(
          Thread.create(thread, {
            ...ASKS,
            modelSelection: {
              instanceId: ProviderInstanceId.make("claude"),
              model: "claude-sonnet-4-6",
            },
          }),
        ),
        Story.when(Thread.send(thread, "working")),
        Story.turnStarts(thread, "working", { provider: claude }),
        peer.send(thread, "waiting", "when ready"),
        Story.emit(Provider.turnCompleted(thread)),
        Story.when(
          change === "mode"
            ? Thread.setRuntimeMode(thread, "full-access")
            : Thread.switchProvider(thread, {
                instanceId: ProviderInstanceId.make("copilot"),
                model: "gpt-5",
              }),
        ),
        ...(change === "provider"
          ? [
              Story.call(claude.unloadThread, { threadId: thread }),
              Story.succeed(claude.unloadThread),
            ]
          : []),
        peer.sees([[thread, false]]),
        peer.refused(thread, "not_messageable"),
        deliver,
        noWaitingMessages,
        Story.runs(thread, ["completed"]),
      );
    },
  );

  it.effect("a replacement pairing leaves the previous queue and in-flight reads behind", () => {
    const story = Story.make({ name: "peer-replaced" });
    const peer = pairedPeer();
    const t1 = Thread.ref("peer-replaced");
    return story(
      peer.pair,
      Story.when(Thread.create(t1, ASKS)),
      ...running(t1, "active"),
      peer.send(t1, "one", "old request"),
      peer.as("pairs again with a new name and grant", (inbox, previous) =>
        Effect.gen(function* () {
          const { code } = yield* inbox.invite({ label: "Henry", allowFullAccess: true });
          const { token } = yield* inbox.pair({ code, environmentId: previous.environmentId });
          const next = Option.getOrThrow(yield* inbox.authenticate(token));
          assert.strictEqual(next.peerId, previous.peerId);
          assert.notStrictEqual(next.grantId, previous.grantId);
          assert.isFalse(yield* inbox.revoke(previous.peerId, previous));
          assert.isTrue(Option.isSome(yield* inbox.authenticate(token)));
          const read = yield* inbox
            .readThread(previous, { threadId: t1, limit: 10 })
            .pipe(Effect.flip);
          assert.strictEqual(read._tag, "PeerRequestRefusedError");
          const list = yield* inbox.listThreads(previous, { limit: 10 }).pipe(Effect.flip);
          assert.strictEqual(list._tag, "PeerRequestRefusedError");
          const store = yield* PeerMessageStore;
          assert.isEmpty((yield* store.get).queue);
        }),
      ),
      Story.emit(Provider.turnCompleted(t1)),
      deliver,
      Story.runs(t1, ["completed"]),
    );
  });

  it.effect("a grant expiring while busy prevents both reads and delivery", () => {
    const story = Story.make({ name: "peer-expiry" });
    const t1 = Thread.ref("peer-expiry");
    let token = "";
    return story(
      Story.when(Thread.create(t1, ASKS)),
      ...running(t1, "active"),
      Story.peer("queues a message for the next minute", (inbox) =>
        Effect.gen(function* () {
          const grantExpiresAt = DateTime.add(yield* DateTime.now, { minutes: 1 });
          const { code } = yield* inbox.invite({
            label: "Nathaniel",
            allowFullAccess: false,
            grantExpiresAt,
          });
          const paired = yield* inbox.pair({ code, environmentId: EnvironmentId.make("theirs") });
          token = paired.token;
          assert.deepEqual(paired.grantExpiresAt, grantExpiresAt);
          const grant = Option.getOrThrow(yield* inbox.authenticate(token));
          yield* inbox.receive(grant, {
            threadId: t1,
            text: "ping",
            messageId: MessageId.make("one"),
            hopCount: 0,
          });
        }),
      ),
      Story.advance("1 minute"),
      Story.peer("the grant has expired", (inbox) =>
        Effect.gen(function* () {
          assert.isTrue(Option.isNone(yield* inbox.authenticate(token)));
          const store = yield* PeerMessageStore;
          const expired = (yield* store.get).inbound[0]!;
          const refused = yield* inbox.listThreads(expired, { limit: 10 }).pipe(Effect.flip);
          assert.strictEqual(refused._tag, "PeerRequestRefusedError");
        }),
      ),
      Story.emit(Provider.turnCompleted(t1)),
      deliver,
      Story.runs(t1, ["completed"]),
    );
  });

  it.effect("shows a thread that runs commands without asking, but takes no message for it", () => {
    const story = Story.make({ name: "peer-mode" });
    const [careful, trusted] = [pairedPeer(), pairedPeer("Henry", true)];
    const t1 = Thread.ref("peer-mode");
    return story(
      Story.when(Thread.create(t1, { runtimeMode: "full-access" })),
      careful.pair,
      careful.sees([[t1, false]]),
      careful.refused(t1, "not_messageable"),
      careful.refused(Thread.ref("nowhere"), "not_found"),
      trusted.pair,
      trusted.sees([[t1, true]]),
      trusted.send(t1, "one", "go ahead"),
      Story.turnStarts(t1, /go ahead$/, { isolated: true, runtimeMode: "full-access" }),
      Story.emit(Provider.turnCompleted(t1)),
    );
  });

  it.effect(
    "asks before every action in a turn that reads a peer's thread, whatever the mode",
    () => {
      const story = Story.make({ name: "peer-continuation" });
      const t1 = Thread.ref("peer-continuation");
      const owner = {
        peerId: PeerId.make("theirs"),
        label: "Nathaniel",
        hopCount: 0,
      };
      return story(
        Story.when(Thread.create(t1, { runtimeMode: "full-access" })),
        ...running(t1, "what are they working on?"),
        Story.peer("answers the agent's read", (inbox) =>
          Effect.gen(function* () {
            const store = yield* PeerMessageStore;
            yield* store.modify((state) => [
              undefined,
              {
                ...state,
                // A grant in the other direction must never raise a read's permission ceiling.
                inbound: [
                  {
                    peerId: owner.peerId,
                    label: owner.label,
                    environmentId: EnvironmentId.make("env-theirs"),
                    tokenHash: "a".repeat(64),
                    allowFullAccess: true,
                    createdAt: DateTime.makeUnsafe("2026-12-29T00:00:00Z"),
                  },
                ],
                outbound: [
                  {
                    ...owner,
                    environmentId: EnvironmentId.make("env-theirs"),
                    url: "https://theirs.example",
                    secretName: "theirs",
                    createdAt: DateTime.makeUnsafe("2026-12-29T00:00:00Z"),
                  },
                ],
              },
            ]);
            yield* inbox.continueWith({ threadId: t1, owner, text: "They are on the parser." });
          }),
        ),
        Story.emit(Provider.turnCompleted(t1)),
        deliver,
        Story.turnStarts(t1, /They are on the parser\.$/, {
          isolated: true,
          runtimeMode: "approval-required",
        }),
        Story.emit(Provider.turnCompleted(t1)),
        Story.when(Thread.send(t1, "thanks")),
        Story.turnStarts(t1, "thanks", { isolated: false, runtimeMode: "full-access" }),
        Story.emit(Provider.turnCompleted(t1)),
      );
    },
  );

  it.effect("never resumes a peer's turn after a failure or a restart", () => {
    const story = Story.make({
      name: "peer-recovery",
      continueThreadsAfterServerUpdate: true,
    });
    const peer = pairedPeer();
    const t1 = Thread.ref("peer-recovery");
    return story(
      peer.pair,
      Story.when(Thread.create(t1, ASKS)),
      peer.send(t1, "one", "ping"),
      Story.turnStarts(t1, delivered("ping")),
      Story.when(Thread.queue(t1, "mine")),
      Story.emit(Provider.turnFailed(t1, { message: "Provider failed" })),
      // Stored so that no build resumes it, yet the owner's own message still waits for them.
      Story.runs(t1, ["cancelled", "queued:held"]),
      Story.when(Thread.resumeQueue(t1)),
      Story.turnStarts(t1, "mine"),
      Story.emit(Provider.turnCompleted(t1)),
      peer.send(t1, "two", "pong"),
      Story.turnStarts(t1, delivered("pong")),
      Story.reconcile("startup"),
      Story.runs(t1, ["cancelled", "completed", "cancelled"]),
    );
  });

  it.effect("refuses a peer's message that did not come through its queue", () => {
    const story = Story.make({ name: "peer-forged" });
    const t1 = Thread.ref("peer-forged");
    return story(
      Story.when(Thread.create(t1, ASKS)),
      Story.when(
        Thread.send(t1, "[From Nathaniel]\n\nhi", {
          createdBy: "agent",
          linkedSender: {
            environmentId: EnvironmentId.make("peer-owner:x"),
            threadId: ThreadId.make("peer-message:x:none"),
            title: "Nathaniel",
            receiverLabel: "Story",
            peerOwner: { peerId: PeerId.make("x"), label: "Nathaniel", hopCount: 0 },
          },
        }),
      ),
      Story.rejected("OrchestratorPeerMessageRefusedError"),
      Story.runs(t1, []),
    );
  });

  it.effect("the owner's queue waits out a usage limit a peer's turn ran into", () => {
    const story = Story.make({ name: "peer-limit" });
    const peer = pairedPeer();
    const t1 = Thread.ref("peer-limit");
    return story(
      peer.pair,
      Story.when(Thread.create(t1, ASKS)),
      peer.send(t1, "one", "ping"),
      Story.turnStarts(t1, delivered("ping")),
      Story.when(Thread.queue(t1, "mine")),
      Story.emit(
        Provider.turnFailed(t1, {
          message: "Usage limit reached",
          class: "usage_limit",
          code: "usage_limit",
          resetInMs: 60 * 60_000,
        }),
      ),
      Story.resumeQueuedRuns(),
      Story.runs(t1, ["cancelled", "queued"]),
      Story.advance("61 minutes"),
      Story.resumeQueuedRuns(),
      Story.turnStarts(t1, "mine"),
      Story.emit(Provider.turnCompleted(t1)),
    );
  });

  it.effect("holds the owner's queue when a peer's turn could not start", () => {
    const story = Story.make({ name: "peer-start-failure" });
    const peer = pairedPeer();
    const t1 = Thread.ref("peer-start-failure");
    return story(
      peer.pair,
      Story.when(Thread.create(t1, ASKS)),
      peer.send(t1, "one", "ping"),
      Story.call(Provider.startTurn, { threadId: t1, text: delivered("ping") }),
      Story.when(Thread.queue(t1, "mine")),
      Story.fail(Provider.startTurn, Provider.startError("provider is gone")),
      Story.runs(t1, ["cancelled", "queued:held"]),
      Story.projection(t1, (p) => {
        // The owner sees whose message it was and why nothing answered it.
        const shown = p.visibleTurnItems.map(({ item }) => item.type);
        assert.includeMembers(shown, ["user_message", "error"]);
      }),
    );
  });

  const codexModel = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };
  const claudeModel = { instanceId: ProviderInstanceId.make("claude"), model: "claude-sonnet-4-6" };
  it.effect.each(["the same provider", "another provider"] as const)(
    "a peer's message the provider dropped never reaches a later turn on %s",
    (next) => {
      const story = Story.make({
        name: `peer-dropped-${next.replaceAll(" ", "-")}`,
        providers: { codex: { driver: "codex" }, claude: { driver: "claudeAgent" } },
      });
      const { codex, claude } = story.providers;
      const peer = pairedPeer();
      const t1 = Thread.ref(`peer-dropped-${next.replaceAll(" ", "-")}`);
      const same = next === "the same provider";
      return story(
        peer.pair,
        Story.when(Thread.create(t1, { ...ASKS, modelSelection: codexModel })),
        Story.when(Thread.send(t1, "my question")),
        Story.turnStarts(t1, "my question", { provider: codex }),
        Story.emit(Provider.assistantMessage(t1, "my answer")),
        Story.emit(Provider.turnCompleted(t1)),
        peer.send(t1, "one", "PEER_TEXT"),
        Story.turnStarts(t1, delivered("PEER_TEXT"), { provider: codex, isolated: true }),
        Story.emit(Provider.turnInterrupted(t1, { promptDropped: true })),
        Story.when(
          Thread.send(t1, "carry on", { modelSelection: same ? codexModel : claudeModel }),
        ),
        ...(same
          ? []
          : [Story.call(codex.unloadThread, { threadId: t1 }), Story.succeed(codex.unloadThread)]),
        Story.turnStarts(t1, same ? "carry on" : /^(?![^]*PEER_TEXT)[^]*my answer[^]*carry on$/, {
          provider: same ? codex : claude,
          isolated: false,
        }),
        Story.emit(Provider.turnCompleted(t1)),
      );
    },
  );

  it.effect("does not move a thread that holds a peer's text", () => {
    const story = Story.make({ name: "peer-move" });
    const peer = pairedPeer();
    const t1 = Thread.ref("peer-move");
    return story(
      peer.pair,
      Story.when(Thread.create(t1, ASKS)),
      peer.send(t1, "one", "ping"),
      Story.turnStarts(t1, delivered("ping")),
      Story.emit(Provider.turnCompleted(t1)),
      Story.when(Thread.move(t1)),
      Story.rejected("OrchestratorPeerTurnError"),
      ...settledTurn(t1, "mine", "done"),
      Story.when(Thread.move(t1)),
      Story.projection(t1, (p) => assert.strictEqual(p.thread.handoff?.state, "pending")),
    );
  });

  it.effect("gives back a thread a build without peer messages had to leave alone", () => {
    const story = Story.make({ name: "peer-quarantine" });
    const [kept, reopened] = [Thread.ref("peer-kept"), Thread.ref("peer-reopened")];
    const at: Array<{ readonly threadId: ThreadId; readonly archivedAt: DateTime.Utc }> = [];
    const noteArchive = (threadId: ThreadId, by = 0) =>
      Story.projection(threadId, ({ thread }) => {
        assert.isNotNull(thread.archivedAt);
        at.push({ threadId, archivedAt: DateTime.add(thread.archivedAt!, { minutes: by }) });
      });
    const archived = (threadId: ThreadId, expected: boolean) =>
      Story.projection(threadId, ({ thread }) =>
        assert.strictEqual(thread.archivedAt !== null, expected),
      );
    return story(
      ...[kept, reopened].flatMap((threadId) => [
        Story.when(Thread.create(threadId, ASKS)),
        Story.when(Thread.archive(threadId)),
      ]),
      noteArchive(kept),
      // Its owner archived this one again after the quarantine.
      noteArchive(reopened, -5),
      Story.peer("the server starts again", (inbox) =>
        Effect.gen(function* () {
          const store = yield* PeerMessageStore;
          yield* store.modify((state) => [undefined, { ...state, quarantined: at }]);
          yield* inbox.deliver;
          assert.deepStrictEqual((yield* store.get).quarantined, []);
        }),
      ),
      archived(kept, false),
      archived(reopened, true),
    );
  });
});
