import { CommandId, EnvironmentId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { OrchestrationV2ProjectedTurnItem } from "@t3tools/contracts/orchestrationV2";
import {
  MAX_PEER_HOPS,
  type PeerId,
  type PeerInviteInput,
  PeerMessageRefusal,
  type PeerMessageOwner,
  type PeerMessagePairRequest,
  type PeerMessagePairResult,
  type PeerMessageSendRequest,
  type PeerMessageSendResult,
  type PeerMessageThread,
  type PeerMessageThreadDetail,
  type PeerMessageThreadPage,
} from "@t3tools/contracts/peerMessage";
import * as Cache from "effect/Cache";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Hex from "effect/encoding/Hex";
import * as Latch from "effect/Latch";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import { forkParked } from "../serverActivation.ts";
import { ThreadWorktreeRestore } from "../workspace/restoreMissingWorktree.ts";
import { releaseQuarantine, taintedThreadIds } from "./peerQuarantine.ts";
import { peerRefusal, type PeerAdmissionReads } from "./peerAdmission.ts";
import { currentGrant, issueInvite, withdrawGrants, unexpired } from "./peerGrants.ts";
import * as PeerMessageStore from "./PeerMessageStore.ts";
import { isPeerTextTooLong, peerMessageText } from "./peerMessageText.ts";
import { activeTaint, isHiddenFromPeers, withUnrecordedRuns } from "./peerTaint.ts";
import { isPeerReadable } from "./peerVisibility.ts";

const DELIVERY_INTERVAL = Duration.seconds(3);
/** A thread that stays busy this long no longer gets the message. */
const UNDELIVERED_TTL = Duration.hours(24);
/** How often to look for queues that waited out a usage limit a peer's turn ran into. */
const QUEUE_INTERVAL = Duration.minutes(1);
const MAX_QUEUED_PER_PEER = 20;
const SENDS_PER_MINUTE = 20;
const READS_PER_MINUTE = 120;

/** Why a request from a peer was not served. It says no more than the peer may know. */
export class PeerRequestRefusedError extends Schema.TaggedError<PeerRequestRefusedError>()(
  "PeerRequestRefusedError",
  { reason: PeerMessageRefusal },
) {}

export class PeerPairingError extends Schema.TaggedError<PeerPairingError>()(
  "PeerPairingError",
  {},
) {
  override get message(): string {
    return "That code is wrong, used or expired. Ask for a new one.";
  }
}

/** Something here failed. The peer learns only that. */
export class PeerInboxError extends Schema.TaggedError<PeerInboxError>()("PeerInboxError", {
  cause: Schema.Defect(),
}) {
  override get message(): string {
    return "Peer messages could not be read or saved here. The server log has details.";
  }
}

type Failure = PeerRequestRefusedError | PeerInboxError;

export class PeerInbox extends Context.Service<
  PeerInbox,
  {
    /** A one-time code that lets someone else's environment read and message threads here. */
    readonly invite: (
      input: PeerInviteInput,
    ) => Effect.Effect<{ readonly code: string; readonly expiresAt: DateTime.Utc }, PeerInboxError>;
    readonly pair: (
      input: PeerMessagePairRequest,
    ) => Effect.Effect<PeerMessagePairResult, PeerPairingError | PeerInboxError>;
    readonly authenticate: (
      token: string,
    ) => Effect.Effect<Option.Option<PeerMessageStore.PeerInboundGrant>, PeerInboxError>;
    /** Ends the peer's access and drops what it has waiting. */
    readonly revoke: (
      peerId: PeerId,
      authenticated?: PeerMessageStore.PeerInboundGrant,
      revokedGrantId?: string,
    ) => Effect.Effect<boolean, PeerInboxError>;
    readonly listThreads: (
      grant: PeerMessageStore.PeerInboundGrant,
      page: { readonly cursor?: string | undefined; readonly limit: number },
    ) => Effect.Effect<PeerMessageThreadPage, Failure>;
    readonly readThread: (
      grant: PeerMessageStore.PeerInboundGrant,
      input: {
        readonly threadId: ThreadId;
        readonly beforePosition?: number | undefined;
        readonly limit: number;
      },
    ) => Effect.Effect<PeerMessageThreadDetail, Failure>;
    readonly receive: (
      grant: PeerMessageStore.PeerInboundGrant,
      request: PeerMessageSendRequest,
    ) => Effect.Effect<PeerMessageSendResult, Failure>;
    /** Whether a thread here can take what its agent read from a peer. */
    readonly canContinue: (
      threadId: ThreadId,
      peerId: PeerId,
      grantId?: PeerId,
    ) => Effect.Effect<boolean, PeerInboxError>;
    /** Queues what an agent here read from a peer, as an isolated turn on that agent's thread. */
    readonly continueWith: (input: {
      readonly threadId: ThreadId;
      readonly owner: PeerMessageOwner;
      readonly text: string;
    }) => Effect.Effect<void, PeerInboxError>;
    /** Starts one turn for each idle thread with a message waiting. */
    readonly deliver: Effect.Effect<void, PeerInboxError>;
    /** Delivers until its scope closes. */
    readonly start: Effect.Effect<void, never, Scope.Scope>;
  }
>()("t3/peerMessage/PeerInbox") {}

const refuse = (reason: PeerMessageRefusal) => new PeerRequestRefusedError({ reason });

/** At most `limit` calls a minute for each key, counted here only. */
const makeRateLimit = (limit: number) => {
  const windows = new Map<string, { readonly startedAt: number; readonly count: number }>();
  return (key: string) =>
    Effect.flatMap(Clock.currentTimeMillis, (now) => {
      const current = windows.get(key);
      const open = current !== undefined && now - current.startedAt < 60_000;
      const next = open ? { ...current, count: current.count + 1 } : { startedAt: now, count: 1 };
      windows.set(key, next);
      return next.count > limit ? Effect.fail(refuse("too_many")) : Effect.void;
    });
};

const pageCursor = (thread: { readonly id: ThreadId; readonly updatedAt: DateTime.Utc }) =>
  `${DateTime.toEpochMillis(thread.updatedAt)}:${thread.id}`;

const make = Effect.gen(function* () {
  const store = yield* PeerMessageStore.PeerMessageStore;
  const secrets = yield* ServerSecretStore.ServerSecretStore;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const adapters = yield* ProviderAdapterRegistry.ProviderAdapterRegistryV2;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const random = yield* SecureRandom.SecureRandom;
  const digest = yield* Digest.Digest;
  const worktrees = yield* ThreadWorktreeRestore;
  const waiting = yield* Latch.make(false);
  const delivering = yield* Semaphore.make(1);
  const limitSends = makeRateLimit(SENDS_PER_MINUTE);
  const limitReads = makeRateLimit(READS_PER_MINUTE);

  const sha256 = (text: string) =>
    digest
      .digest(Digest.sha256, new TextEncoder().encode(text))
      .pipe(Effect.map(Hex.encode), Effect.orDie);

  const orInternal = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    effect.pipe(
      Effect.tapError((cause) => Effect.logWarning("A peer message request failed", { cause })),
      Effect.mapError((cause) => new PeerInboxError({ cause })),
    );

  // What cannot be read counts as missing, which hides the thread.
  const reads = {
    thread: (threadId: ThreadId) =>
      threads
        .getThreadRecords(threadId, ["contextTransfers"])
        .pipe(Effect.orElseSucceed(() => null)),
    driver: (instanceId: ProviderInstanceId) =>
      adapters.get(instanceId).pipe(
        Effect.map((adapter): string => adapter.driver),
        Effect.orElseSucceed(() => ""),
      ),
  } satisfies PeerAdmissionReads<never, never>;

  // Runs made while a build without peer support was installed are found once, before any peer
  // reads a thread they are on.
  let reconciled = false;
  const reconcile = yield* Semaphore.make(1);
  const ready = Effect.suspend(() =>
    reconciled
      ? Effect.void
      : Effect.gen(function* () {
          if (reconciled) return;
          const state = yield* store.get;
          for (const threadId of Object.keys(state.threads).map((id) => ThreadId.make(id))) {
            if (activeTaint(state, threadId) === null) continue;
            if ((yield* threads.getThreadShell(threadId)) === null) continue;
            const { runs } = yield* threads.getThreadRecords(threadId, ["runs"]);
            yield* store.modify((current) => [
              undefined,
              withUnrecordedRuns(current, threadId, runs),
            ]);
          }
          reconciled = true;
        }).pipe(reconcile.withPermit),
  );

  const grantServices = yield* Effect.context<SecureRandom.SecureRandom | Digest.Digest>();
  const invite: PeerInbox["Service"]["invite"] = (input) =>
    issueInvite(store, input).pipe(Effect.provide(grantServices), orInternal);

  const pair: PeerInbox["Service"]["pair"] = Effect.fn("PeerInbox.pair")(function* (input) {
    const token = Base64Url.encode(yield* random.randomBytes(32).pipe(Effect.orDie));
    const environmentId = yield* environment.getEnvironmentId;
    const now = yield* DateTime.now;
    const codeHash = yield* sha256(input.code);
    const tokenHash = yield* sha256(token);
    if (input.environmentId === environmentId) return yield* new PeerPairingError();
    const paired = yield* store
      .modify<PeerMessageStore.PeerInboundGrant | undefined>((state) => {
        const found = state.invites.find((each) => each.codeHash === codeHash);
        if (found === undefined || !DateTime.isGreaterThan(found.expiresAt, now)) {
          return [undefined, state];
        }
        const known =
          state.inbound.find((each) => each.environmentId === input.environmentId) ??
          state.outbound.find((each) => each.environmentId === input.environmentId);
        const grant: PeerMessageStore.PeerInboundGrant = {
          // One id per environment, so an answer goes back over the grant in the other direction.
          peerId: known?.peerId ?? found.peerId,
          grantId: found.peerId,
          ...(found.grantExpiresAt === undefined ? {} : { expiresAt: found.grantExpiresAt }),
          label: found.label,
          environmentId: input.environmentId,
          tokenHash,
          allowFullAccess: found.allowFullAccess,
          createdAt: now,
        };
        return [
          grant,
          {
            ...state,
            invites: state.invites.filter((each) => each !== found),
            queue: state.queue.filter(
              (each) => each.kind !== "message" || each.owner.peerId !== grant.peerId,
            ),
            inbound: [
              ...state.inbound.filter((each) => each.environmentId !== input.environmentId),
              grant,
            ],
          },
        ];
      })
      .pipe(orInternal);
    if (paired === undefined) return yield* new PeerPairingError();
    return {
      token,
      environmentId,
      ...(paired.grantId === undefined ? {} : { grantId: paired.grantId }),
      ...(paired.expiresAt === undefined ? {} : { grantExpiresAt: paired.expiresAt }),
    };
  });

  const authenticate: PeerInbox["Service"]["authenticate"] = Effect.fn("PeerInbox.authenticate")(
    function* (token) {
      const tokenHash = yield* sha256(token);
      const { inbound } = yield* store.get;
      const now = yield* DateTime.now;
      return Option.fromNullishOr(
        inbound.find((each) => each.tokenHash === tokenHash && unexpired(each, now)),
      );
    },
    orInternal,
  );

  const revoke: PeerInbox["Service"]["revoke"] = Effect.fn("PeerInbox.revoke")(function* (
    peerId,
    authenticated,
    receipt,
  ) {
    const removed = yield* withdrawGrants(
      store,
      peerId,
      authenticated === undefined ? { by: "owner" } : { by: "peer", authenticated, receipt },
    );
    if (removed.outbound) yield* secrets.remove(removed.outbound.secretName);
    return removed.inbound !== undefined || removed.outbound !== undefined;
  }, orInternal);

  const stillAdmitted = Effect.fnUntraced(function* (grant: PeerMessageStore.PeerInboundGrant) {
    const state = yield* store.get.pipe(orInternal);
    if (currentGrant(state.inbound, grant, yield* DateTime.now)?.tokenHash !== grant.tokenHash)
      return yield* refuse("not_found");
    return state;
  });

  /** One request reads each source thread once, however many threads were forked from it. */
  const cachedReads = Effect.map(
    Cache.make({ capacity: Number.MAX_SAFE_INTEGER, lookup: reads.thread }),
    (cache) => ({ ...reads, thread: (threadId: ThreadId) => Cache.get(cache, threadId) }),
  );

  const listThreads: PeerInbox["Service"]["listThreads"] = Effect.fn("PeerInbox.listThreads")(
    function* (grant, page) {
      yield* limitReads(grant.peerId);
      yield* ready.pipe(orInternal);
      const state = yield* stillAdmitted(grant);
      const open = (yield* threads
        .listProjectThreads({ includeSubagents: false })
        .pipe(orInternal)).filter(
        (thread) => thread.settledAt === null && thread.settledOverride !== "settled",
      );
      const start =
        page.cursor === undefined
          ? 0
          : open.findIndex((thread) => pageCursor(thread) === page.cursor) + 1;
      if (page.cursor !== undefined && start === 0) return { threads: [], nextCursor: null };
      const cached = yield* cachedReads;
      const found: Array<PeerMessageThread> = [];
      let last: string | null = null;
      let nextCursor: string | null = null;
      for (const candidate of open.slice(start)) {
        if (found.length === page.limit) {
          nextCursor = last;
          break;
        }
        last = pageCursor(candidate);
        if (!(yield* isPeerReadable(candidate.id, cached.thread))) continue;
        const shell = yield* threads.getThreadShell(candidate.id).pipe(orInternal);
        if (shell === null) continue;
        const refusal = yield* peerRefusal(
          state,
          { kind: "message", owner: grant, threadId: candidate.id },
          cached,
        );
        found.push({
          threadId: candidate.id,
          title: shell.title,
          status: shell.status,
          messageable: refusal === undefined,
          updatedAt: candidate.updatedAt,
        });
      }
      // A source may have settled while the rest of the page was being read.
      const finalReads = yield* cachedReads;
      const visible = yield* Effect.filter(found, (entry) =>
        isPeerReadable(entry.threadId, finalReads.thread),
      );
      yield* stillAdmitted(grant);
      return { threads: visible, nextCursor: visible.length === found.length ? nextCursor : null };
    },
  );

  const readThread: PeerInbox["Service"]["readThread"] = Effect.fn("PeerInbox.readThread")(
    function* (grant, input) {
      yield* limitReads(grant.peerId);
      yield* ready.pipe(orInternal);
      const page = yield* threads
        .getTimelinePage(input.threadId, {
          view: "messages",
          limit: input.limit,
          beforePosition: input.beforePosition ?? Number.MAX_SAFE_INTEGER,
        })
        .pipe(Effect.option);
      const shell = yield* threads.getThreadShell(input.threadId).pipe(Effect.option);
      // Read after the text, so a thread that was settled meanwhile is not shown.
      const readable = yield* isPeerReadable(input.threadId, reads.thread);
      const title = Option.getOrNull(shell)?.title;
      if (!readable || Option.isNone(page) || title === undefined)
        return yield* refuse("not_found");
      const state = yield* stillAdmitted(grant);
      const first = page.value.items[0]?.position;
      return {
        threadId: input.threadId,
        title,
        items: page.value.items.flatMap((entry) => shownItem(state, entry)),
        beforePosition: page.value.hasEarlier && first !== undefined ? first : null,
      };
    },
  );

  const receive: PeerInbox["Service"]["receive"] = Effect.fn("PeerInbox.receive")(
    function* (grant, request) {
      yield* limitSends(grant.peerId);
      if (yield* store.onHold.pipe(orInternal)) return yield* refuse("held");
      if (isPeerTextTooLong(request.text)) return yield* refuse("too_long");
      yield* ready.pipe(orInternal);
      const { threadId } = request;
      const owner: PeerMessageOwner = {
        peerId: grant.peerId,
        ...(grant.grantId === undefined ? {} : { grantId: grant.grantId }),
        label: grant.label,
        hopCount: request.hopCount,
        ...(request.replyThreadId === undefined ? {} : { replyThreadId: request.replyThreadId }),
      };
      const refusal = yield* peerRefusal(
        yield* store.get.pipe(orInternal),
        { kind: "message", owner, threadId },
        reads,
      );
      if (refusal === "hidden") return yield* refuse("not_found");
      if (refusal !== undefined) return yield* refuse("not_messageable");
      if (request.hopCount >= MAX_PEER_HOPS) return yield* refuse("hop_limit");
      const id = yield* sha256(`${grant.environmentId}\n${threadId}\n${request.messageId}`);
      const messageId = MessageId.make(`message:peer:${id}`);
      const delivered = yield* threads.getMessagesById(threadId, [messageId]).pipe(orInternal);
      if (delivered.has(messageId)) {
        yield* stillAdmitted(grant);
        return { receipt: "duplicate" as const };
      }
      const receivedAt = yield* DateTime.now;
      const receipt = yield* store
        .modify(
          (
            state,
          ): readonly [PeerMessageSendResult["receipt"] | PeerMessageRefusal, typeof state] => {
            if (currentGrant(state.inbound, grant, receivedAt)?.tokenHash !== grant.tokenHash) {
              return ["not_found", state];
            }
            if (state.queue.some((each) => each.messageId === messageId))
              return ["duplicate", state];
            const mine = state.queue.filter((each) => each.owner.peerId === grant.peerId);
            if (mine.length >= MAX_QUEUED_PER_PEER) return ["too_many", state];
            return [
              "queued",
              {
                ...state,
                queue: [
                  ...state.queue,
                  {
                    kind: "message",
                    owner,
                    threadId,
                    commandId: CommandId.make(`command:peer:${id}`),
                    messageId,
                    text: peerMessageText(grant.label, request.text),
                    receivedAt,
                  },
                ],
              },
            ];
          },
        )
        .pipe(orInternal);
      if (receipt !== "queued" && receipt !== "duplicate") return yield* refuse(receipt);
      yield* waiting.open;
      return { receipt };
    },
  );

  const canContinue: PeerInbox["Service"]["canContinue"] = Effect.fn("PeerInbox.canContinue")(
    function* (threadId, peerId, grantId) {
      const refusal = yield* peerRefusal(
        yield* store.get,
        {
          kind: "continuation",
          owner: { peerId, ...(grantId === undefined ? {} : { grantId }) },
          threadId,
        },
        reads,
      );
      return refusal === undefined;
    },
    orInternal,
  );

  const continueWith: PeerInbox["Service"]["continueWith"] = Effect.fn("PeerInbox.continueWith")(
    function* ({ threadId, owner, text }) {
      const id = Base64Url.encode(yield* random.randomBytes(18).pipe(Effect.orDie));
      const receivedAt = yield* DateTime.now;
      const queued = yield* store.modify((state) => {
        if (currentGrant(state.outbound, owner, receivedAt) === undefined) return [false, state];
        return [
          true,
          {
            ...state,
            queue: [
              ...state.queue,
              {
                kind: "continuation" as const,
                owner: { ...owner, fromRead: true },
                threadId,
                commandId: CommandId.make(`command:peer-read:${id}`),
                messageId: MessageId.make(`message:peer-read:${id}`),
                text: `[From ${owner.label}]\n\n${text}`,
                receivedAt,
              },
            ],
          },
        ];
      });
      if (!queued) return yield* Effect.fail("The pairing changed during this read.");
      yield* waiting.open;
    },
    orInternal,
  );

  const deliverOne = Effect.fn("PeerInbox.deliverOne")(function* (
    message: PeerMessageStore.QueuedPeerMessage,
  ) {
    const { threadId, owner } = message;
    const drop = (reason: string) =>
      store
        .modify((state) => [
          undefined,
          { ...state, queue: state.queue.filter((each) => each.commandId !== message.commandId) },
        ])
        .pipe(
          Effect.andThen(
            reason === "delivered"
              ? Effect.void
              : Effect.logWarning("Dropped a peer message", { threadId, reason }),
          ),
        );
    // Fails on a database that cannot be read now, which must not count as a hidden thread.
    const shell = yield* threads.getThreadShell(threadId);
    const refusal = yield* peerRefusal(yield* store.get, message, reads);
    if (refusal !== undefined) return yield* drop(refusal);
    const age = DateTime.distance(message.receivedAt, yield* DateTime.now);
    if (Duration.isGreaterThan(age, UNDELIVERED_TTL)) return yield* drop("expired");
    if (shell === null || shell.activeRunId !== null) return;
    const { thread } = yield* threads.getThreadRecords(threadId, []);
    yield* worktrees.restore(thread);
    const { label: receiverLabel } = yield* environment.getDescriptor;
    yield* threads
      .dispatch({
        type: "message.dispatch",
        commandId: message.commandId,
        threadId,
        messageId: message.messageId,
        text: message.text,
        attachments: [],
        // Ids no linked environment or local thread can have, so clients find no thread to open.
        linkedSender: {
          environmentId: EnvironmentId.make(`peer-owner:${owner.peerId}`),
          threadId: ThreadId.make(`peer-message:${owner.peerId}:${owner.replyThreadId ?? "none"}`),
          // Stock clients display the linked title and know nothing about peerOwner.
          title: `${owner.label}'s agent`,
          receiverLabel,
          peerOwner: owner,
        },
        dispatchMode: { type: "start_immediately" },
        createdBy: "agent",
        creationSource: "web",
      })
      .pipe(
        Effect.andThen(drop("delivered")),
        Effect.catchTags({
          OrchestratorPeerMessageRefusedError: ({ reason }) =>
            reason === "busy" || reason === "held" ? Effect.void : drop(reason),
          OrchestratorCommandPreviouslyRejectedError: () => drop("rejected"),
          OrchestratorCommandIdConflictError: () => drop("rejected"),
          OrchestratorCommandRejectedError: () => drop("rejected"),
        }),
      );
  });

  const deliver: PeerInbox["Service"]["deliver"] = Effect.gen(function* () {
    yield* waiting.close;
    const state = yield* store.get;
    if (state.queue.length === 0 && state.quarantined.length === 0) return;
    if (yield* store.onHold) return;
    yield* ready;
    yield* releaseQuarantine(threads);
    const firsts = new Map<ThreadId, PeerMessageStore.QueuedPeerMessage>();
    for (const message of (yield* store.get).queue) {
      if (!firsts.has(message.threadId)) firsts.set(message.threadId, message);
    }
    yield* Effect.forEach(
      firsts.values(),
      (message) =>
        deliverOne(message).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("Failed to deliver a peer message", {
              threadId: message.threadId,
              cause,
            }),
          ),
        ),
      { concurrency: 4, discard: true },
    );
  }).pipe(Effect.withSpan("PeerInbox.deliver"), delivering.withPermit, orInternal);

  // Nothing resumes a peer's turn, so its limit's reset would leave the owner's queue waiting.
  const resumeQueues = Effect.gen(function* () {
    if (taintedThreadIds(yield* store.get).length > 0) {
      yield* orchestrator.resumeQueuedRuns;
    }
  }).pipe(Effect.withSpan("PeerInbox.resumeQueues"));

  return PeerInbox.of({
    invite,
    pair,
    authenticate,
    revoke,
    listThreads,
    readThread,
    receive,
    canContinue,
    continueWith,
    deliver,
    // Woken by a new message; otherwise a busy thread's message waits for the next look.
    start: deliver.pipe(
      Effect.ignore({ log: true }),
      Effect.andThen(waiting.await.pipe(Effect.timeoutOption(DELIVERY_INTERVAL))),
      Effect.forever,
      forkParked,
      Effect.andThen(
        resumeQueues.pipe(
          Effect.ignore({ log: true }),
          Effect.delay(QUEUE_INTERVAL),
          Effect.forever,
          forkParked,
        ),
      ),
    ),
  });
});

/** What a peer sees of a timeline item: finished prose, never tools, files, plans or secrets. */
const shownItem = (
  state: PeerMessageStore.PeerMessageState,
  entry: OrchestrationV2ProjectedTurnItem,
): PeerMessageThreadDetail["items"] => {
  const { item, position } = entry;
  if (item.type !== "user_message" && item.type !== "assistant_message") return [];
  if (item.type === "assistant_message" && item.streaming) return [];
  if (isHiddenFromPeers(state, entry)) return [];
  const createdAt = item.startedAt ?? item.updatedAt;
  const role = item.type === "user_message" ? "user" : "assistant";
  return [{ position, role, text: item.text, createdAt }];
};

export const layer = Layer.effect(PeerInbox, make);
