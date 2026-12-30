import { MessageId, type RunId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  type PeerId,
  type PeerMessageThreadDetail,
  type PeerMessageThreadPage,
  PeerThreadRef,
} from "@t3tools/contracts/peerMessage";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as DateTime from "effect/DateTime";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as Schema from "effect/Schema";

import { currentGrant } from "../../../peerMessage/peerGrants.ts";
import * as PeerInbox from "../../../peerMessage/PeerInbox.ts";
import * as PeerMessageClient from "../../../peerMessage/PeerMessageClient.ts";
import type { PeerOutboundGrant } from "../../../peerMessage/PeerMessageStore.ts";
import * as PeerMessageStore from "../../../peerMessage/PeerMessageStore.ts";
import { neutralizePeerText, untrustedPeerContent } from "../../../peerMessage/peerMessageText.ts";
import { activeTaint } from "../../../peerMessage/peerTaint.ts";
import { callerLinkOrigin } from "../../linkOrigin.ts";
import * as McpClientInput from "../../McpClientInput.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { readCaller } from "../../threadAccess.ts";
import { PeerMessageToolkit } from "./tools.ts";

const THREADS_PER_PAGE = 30;
const MESSAGES_PER_PAGE = 20;

const isRemoteThread = Schema.is(PeerThreadRef);

const denied = (message: string) =>
  new OrchestratorMcpFailure({ code: "capability_denied", message });
const invalid = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });
const failed = (error: { readonly message: string }) =>
  new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message });

const describeThreads = ({ threads, nextCursor }: PeerMessageThreadPage) =>
  [
    threads.length === 0 ? "No open threads." : "Open threads:",
    ...threads.map(
      (thread) =>
        `- ${neutralizePeerText(thread.title).replaceAll("\n", " ")} (threadId: ${thread.threadId}, ${neutralizePeerText(thread.status)}, ${thread.messageable ? "takes messages" : "read only"})`,
    ),
    ...(nextCursor === null ? [] : [`More: call t3_peer_list with cursor ${nextCursor}`]),
  ].join("\n");

const describeMessages = ({ title, items, beforePosition }: PeerMessageThreadDetail) =>
  [
    `Thread: ${title}`,
    ...items.map(
      (item) =>
        `--- ${item.role === "user" ? "Their user" : "Their agent"}, ${DateTime.formatIso(item.createdAt)}\n${item.text}`,
    ),
    ...(beforePosition === null
      ? []
      : [`More: call t3_peer_read with beforePosition ${beforePosition}`]),
  ].join("\n\n");

const make = Effect.gen(function* () {
  const store = yield* PeerMessageStore.PeerMessageStore;
  const digest = yield* Digest.Digest;
  const sessions = yield* McpProviderSessions.McpProviderSessions;

  const sha256 = (parts: ReadonlyArray<string>) =>
    digest
      .digest(Digest.sha256, new TextEncoder().encode(JSON.stringify(parts)))
      .pipe(Effect.map(Hex.encode), Effect.orDie);

  /** The calling thread, when the work is this user's own. */
  const ownCaller = Effect.fn("PeerMessageToolkit.ownCaller")(function* () {
    const caller = yield* readCaller();
    // A link's agent acts for someone else, at any access level.
    if (callerLinkOrigin(caller) !== undefined) {
      return yield* denied("Work started from a linked environment cannot reach other people.");
    }
    return yield* McpInvocationContext.requireThreadScope(caller.scope, "This tool");
  });

  const peerOf = Effect.fn("PeerMessageToolkit.peerOf")(function* (peerId: PeerId) {
    const client = yield* PeerMessageClient.PeerMessageClient;
    const peers = yield* client.peers.pipe(Effect.mapError(failed));
    const peer = peers.find((each) => each.peerId === peerId);
    return peer ?? (yield* invalid("No peer has that id. Call t3_peer_list without one first."));
  });

  /** Only the person's own answer in T3 Code counts, for exactly the request `parts` names. */
  const approve = Effect.fn("PeerMessageToolkit.approve")(function* (
    key: string,
    parts: ReadonlyArray<string>,
    message: string,
  ) {
    const scope = yield* ownCaller();
    if (!(yield* sessions.areApprovalRequestsShown(scope.thread.providerInstanceId))) {
      return yield* denied(
        "This agent cannot show the user an approval request, so it cannot reach other people.",
      );
    }
    const state = yield* sha256([key, ...parts]);
    const answer = yield* McpClientInput.askApproval({
      key,
      state,
      message: `${message}\n\nRequest ${state.slice(0, 8)}`,
    });
    if (answer === "accepted") return state;
    return yield* denied(
      answer === "asked"
        ? "Waiting for the user's approval."
        : answer === "declined"
          ? "The user declined. Do not ask again unless they bring it up."
          : "The user's approval could not be confirmed, so nothing was sent or read.",
    );
  });

  const requirePeer = Effect.fnUntraced(function* (peer: PeerOutboundGrant) {
    const state = yield* store.get.pipe(Effect.mapError(failed));
    if (currentGrant(state.outbound, peer, yield* DateTime.now)?.secretName !== peer.secretName)
      return yield* denied("The pairing changed. List the peers again.");
  });

  /**
   * Hands over what a peer's thread says. A session that is not isolated can still reach this
   * user's files and tools, so it gets the text only through a new turn that cannot.
   */
  const show = Effect.fn("PeerMessageToolkit.show")(function* (
    peer: PeerOutboundGrant,
    request: ReadonlyArray<string>,
    question: string,
    load: Effect.Effect<string, PeerMessageClient.PeerMessageClientError>,
  ) {
    const { thread } = yield* ownCaller();
    const state = yield* store.get.pipe(Effect.mapError(failed));
    if (activeTaint(state, thread.threadId) !== null) {
      const content = yield* load.pipe(Effect.mapError(failed));
      yield* requirePeer(peer);
      return { status: "shown" as const, content: untrustedPeerContent(peer.label, content) };
    }
    const inbox = yield* PeerInbox.PeerInbox;
    const canContinue = yield* inbox
      .canContinue(thread.threadId, peer.peerId, peer.grantId)
      .pipe(Effect.mapError(failed));
    if (!canContinue) {
      return yield* denied("Only Claude and Codex threads can read other people's threads.");
    }
    yield* approve("peer-read", [peer.grantId ?? "", ...request], question);
    yield* requirePeer(peer);
    const content = yield* load.pipe(Effect.mapError(failed));
    yield* inbox
      .continueWith({
        threadId: thread.threadId,
        owner: {
          peerId: peer.peerId,
          ...(peer.grantId === undefined ? {} : { grantId: peer.grantId }),
          label: peer.label,
          hopCount: 0,
        },
        text: `This is what you asked to read.\n\n${untrustedPeerContent(peer.label, content)}`,
      })
      .pipe(Effect.mapError(failed));
    return {
      status: "opened" as const,
      content:
        "Approved. It opens as a new turn in this thread once this turn ends, so end your turn now.",
    };
  });

  const send = Effect.fn("PeerMessageToolkit.send")(function* (
    input: { readonly peerId: PeerId; readonly threadId: ThreadId; readonly text: string },
    activeRunId: RunId | null,
  ) {
    const peer = yield* peerOf(input.peerId);
    const client = yield* PeerMessageClient.PeerMessageClient;
    yield* approve(
      "peer-send",
      [peer.environmentId, peer.grantId ?? "", input.threadId, input.text],
      `Send this to ${peer.label}'s agent, in their thread ${input.threadId}?\n\n${input.text}`,
    );
    const { thread } = yield* ownCaller();
    yield* requirePeer(peer);
    const taint = activeTaint(yield* store.get.pipe(Effect.mapError(failed)), thread.threadId);
    const { receipt } = yield* client
      .send(peer.peerId, {
        // The same text sent again in one run is the same message, however often it is retried.
        messageId: MessageId.make(
          yield* sha256([thread.threadId, activeRunId ?? "", input.threadId, input.text]),
        ),
        threadId: input.threadId,
        text: input.text,
        ...(isRemoteThread(thread.threadId) ? { replyThreadId: thread.threadId } : {}),
        hopCount: taint === null ? 0 : taint.hopCount + 1,
      })
      .pipe(Effect.mapError(failed));
    return { status: receipt };
  });

  return {
    t3_peer_list: McpToolAccess.actsAsCaller(({ peerId, cursor }) =>
      Effect.gen(function* () {
        yield* ownCaller();
        const client = yield* PeerMessageClient.PeerMessageClient;
        if (peerId === undefined) {
          const peers = yield* client.peers.pipe(Effect.mapError(failed));
          return {
            status: "shown" as const,
            content: "Pass a peerId to list that person's open threads.",
            peers: peers.map((each) => ({ peerId: each.peerId, name: each.label })),
          };
        }
        const peer = yield* peerOf(peerId);
        return yield* show(
          peer,
          ["list", peer.environmentId, cursor ?? ""],
          `Read the list of ${peer.label}'s open threads? It opens in a separate turn without your files and tools.`,
          client
            .listThreads(peerId, { cursor, limit: THREADS_PER_PAGE })
            .pipe(Effect.map(describeThreads)),
        );
      }),
    ),
    t3_peer_read: McpToolAccess.actsAsCaller(({ peerId, threadId, beforePosition }) =>
      Effect.gen(function* () {
        const peer = yield* peerOf(peerId);
        const client = yield* PeerMessageClient.PeerMessageClient;
        return yield* show(
          peer,
          ["read", peer.environmentId, threadId, String(beforePosition ?? "")],
          `Read ${peer.label}'s thread ${threadId}? It opens in a separate turn without your files and tools.`,
          client
            .readThread(peerId, { threadId, beforePosition, limit: MESSAGES_PER_PAGE })
            .pipe(Effect.map(describeMessages)),
        );
      }),
    ),
    t3_peer_send: McpToolAccess.actsAsCaller(send),
  } satisfies McpToolAccess.Handlers<typeof PeerMessageToolkit.tools>;
});

export const layer = McpToolAccess.toLayer(PeerMessageToolkit, make);
