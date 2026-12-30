import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  ProjectId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { type PeerMessageSendRequest, PeerId } from "@t3tools/contracts/peerMessage";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as McpSchema from "effect/ai/McpSchema";

import * as McpToolkitSupport from "../../../../testkit/McpToolkitSupport.ts";
import { CodexProviderCapabilities } from "../../../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as Orchestrator from "../../../orchestration-v2/Orchestrator.ts";
import * as ProviderAdapterRegistry from "../../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as PeerInbox from "../../../peerMessage/PeerInbox.ts";
import * as PeerMessageClient from "../../../peerMessage/PeerMessageClient.ts";
import * as PeerMessageStore from "../../../peerMessage/PeerMessageStore.ts";
import { layerThreadWorktreeRestore } from "../../../workspace/restoreMissingWorktree.ts";
import * as McpClientInput from "../../McpClientInput.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as PeerMessageHandlers from "./handlers.ts";
import { PeerMessageToolkit } from "./tools.ts";

const threadId = ThreadId.make("thread:mine");
const theirs = ThreadId.make("thread:theirs");
const peerId = PeerId.make("n");
const codex = ProviderInstanceId.make("codex");
const now = DateTime.makeUnsafe("2026-12-29T10:00:00Z");
const grant = {
  peerId,
  label: "Nathaniel",
  environmentId: EnvironmentId.make("env-theirs"),
  url: "https://theirs.example",
  secretName: "theirs",
  createdAt: now,
};

/** The peer tools in one thread here, with the other person's machine answering in memory. */
const makeTools = Effect.fn("makePeerTools")(function* (options: { readonly tainted?: true } = {}) {
  const sent = yield* Ref.make<ReadonlyArray<PeerMessageSendRequest>>([]);
  const layerBase = McpToolkitSupport.makeMcpTestBaseLayer({
    prefix: "t3-peer-tools-",
    name: "peer-tools",
    adapterRegistry: ProviderAdapterRegistry.layerFromAdapters([
      McpToolkitSupport.makeScriptedProviderAdapter({
        instanceId: codex,
        driver: ProviderDriverKind.make("codex"),
        model: "gpt-5",
        cwd: process.cwd(),
        capabilities: CodexProviderCapabilities,
        turns: [],
      }),
    ]),
  });
  const layerPeers = Layer.effect(
    PeerMessageClient.PeerMessageClient,
    Effect.map(PeerMessageStore.PeerMessageStore, (store) =>
      PeerMessageClient.PeerMessageClient.of({
        join: () => Effect.succeed(grant),
        leave: () => Effect.succeed({ left: true, confirmed: true }),
        peers: store.get.pipe(
          Effect.map(({ outbound }) => outbound),
          Effect.orDie,
        ),
        listThreads: () =>
          Effect.succeed({
            threads: [
              {
                threadId: theirs,
                title: "Parser",
                status: "idle",
                messageable: true,
                updatedAt: now,
              },
            ],
            nextCursor: null,
          }),
        readThread: () =>
          Effect.succeed({
            threadId: theirs,
            title: "Parser",
            items: [{ position: 1, role: "assistant", text: "THEIR_REPLY", createdAt: now }],
            beforePosition: null,
          }),
        send: (_, request) =>
          Ref.update(sent, (all) => [...all, request]).pipe(Effect.as({ receipt: "queued" })),
      }),
    ),
  );
  const layerSeed = Layer.effectDiscard(
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create"),
        threadId,
        projectId: ProjectId.make("project:mine"),
        title: "Mine",
        modelSelection: { instanceId: codex, model: "gpt-5" },
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      // Only a thread that is running may call tools.
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("send"),
        threadId,
        messageId: MessageId.make("work"),
        text: "Work",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      const store = yield* PeerMessageStore.PeerMessageStore;
      yield* store.modify((state) => [
        undefined,
        {
          ...state,
          outbound: [grant],
          threads:
            options.tainted === true
              ? {
                  [threadId]: {
                    active: { peerId, label: "Nathaniel", hopCount: 2, since: now },
                    runIds: [],
                    peerRunIds: [],
                    itemIds: [],
                    releasedItemIds: [],
                  },
                }
              : {},
        },
      ]);
      const sessions = yield* McpProviderSessions.McpProviderSessions;
      yield* sessions.showsApprovalRequests(codex);
    }),
  );
  const built = yield* Layer.build(
    Layer.merge(McpToolAccess.HandlersLayer.layer(PeerMessageHandlers.layer), layerSeed).pipe(
      Layer.provideMerge(Layer.merge(PeerInbox.layer, layerPeers)),
      Layer.provideMerge(PeerMessageStore.layer),
      Layer.provideMerge(layerThreadWorktreeRestore),
      Layer.provideMerge(McpProviderSessions.layer),
      Layer.provideMerge(layerBase),
    ),
  );
  const toolkit = yield* PeerMessageToolkit.pipe(Effect.provideContext(built));
  const sessions = yield* McpProviderSessions.McpProviderSessions.pipe(
    Effect.provideContext(built),
  );
  const store = yield* PeerMessageStore.PeerMessageStore.pipe(Effect.provideContext(built));

  /**
   * Calls a tool, and calls again with an answer when it asks for one: the client's own, or
   * "in the app", where the person accepted it themselves.
   */
  const call = Effect.fn("callPeerTool")(function* <
    Name extends keyof typeof PeerMessageToolkit.tools,
  >(
    name: Name,
    params: Parameters<typeof toolkit.handle<Name>>[1],
    answer?: "accept" | "decline" | "in the app",
  ) {
    const request = yield* Ref.make<McpSchema.InputRequired | undefined>(undefined);
    const run = (
      reply: Pick<McpSchema.McpRequestContext["Service"], "inputResponses" | "requestState">,
    ) =>
      toolkit.handle(name, params).pipe(
        Stream.unwrap,
        Stream.runCollect,
        Effect.map((chunk) => chunk.at(-1)!.result),
        Effect.provideService(McpClientInput.McpClientInput, { request, sessions }),
        Effect.provideService(McpSchema.McpRequestContext, {
          clientId: 1,
          protocolVersion: "2026-07-28",
          clientCapabilities: { elicitation: { form: {} } } as never,
          ...reply,
        }),
        Effect.provideService(McpInvocationContext.McpInvocationContext, {
          environmentId: EnvironmentId.make("env-local"),
          requestNamespace: "peer-tools",
          thread: { threadId, providerSessionId: "peer-tools", providerInstanceId: codex },
          client: undefined,
          capabilities: new Set(["orchestration"] as const),
          issuedAt: 1,
        }),
        Effect.provideContext(built),
      );
    const first = yield* run({});
    const asked = yield* Ref.get(request);
    if (asked === undefined || answer === undefined) return { result: first, asked };
    const [key, input] = Object.entries(asked.inputRequests ?? {})[0]!;
    if (answer === "in the app") {
      const { message } = input.params as { readonly message: string };
      yield* sessions.answerApprovalRequests(threadId, message, true);
    }
    const result = yield* run({
      requestState: asked.requestState,
      inputResponses: { [key]: { action: answer === "decline" ? answer : "accept" } as never },
    });
    return { result, asked };
  });
  return { call, sent: Ref.get(sent), state: store.get };
});

it.effect("asks before it sends, and a client's word alone is not the person's approval", () =>
  Effect.gen(function* () {
    const tools = yield* makeTools();
    const message = { peerId, threadId: theirs, text: "Is the parser done?" };
    const { asked } = yield* tools.call("t3_peer_send", message);
    assert.include(JSON.stringify(asked), "Is the parser done?");
    assert.include(JSON.stringify(asked), "Nathaniel's agent");
    for (const answer of ["accept", "decline"] as const) {
      const { result } = yield* tools.call("t3_peer_send", message, answer);
      assert.include(JSON.stringify(result), "capability_denied");
    }
    assert.deepEqual(yield* tools.sent, []);

    yield* tools.call("t3_peer_send", message, "in the app");
    const sent = yield* tools.sent;
    assert.lengthOf(sent, 1);
    assert.include(sent[0], { threadId: theirs, text: "Is the parser done?", hopCount: 0 });
  }).pipe(Effect.scoped),
);

it.effect("shows no peer text to a session that can reach this user's things", () =>
  Effect.gen(function* () {
    const tools = yield* makeTools();
    const thread = { peerId, threadId: theirs };
    const refused = yield* tools.call("t3_peer_read", thread, "accept");
    assert.isDefined(refused.asked);
    assert.notInclude(JSON.stringify(refused.result), "THEIR_REPLY");
    assert.deepEqual((yield* tools.state).queue, []);

    // Once approved it waits for a turn of its own, which is isolated.
    const { result } = yield* tools.call("t3_peer_read", thread, "in the app");
    assert.include(JSON.stringify(result), "opened");
    assert.notInclude(JSON.stringify(result), "THEIR_REPLY");
    const { queue } = yield* tools.state;
    assert.deepEqual(
      queue.map((each) => [each.kind, each.threadId, each.text.includes("THEIR_REPLY")]),
      [["continuation", threadId, true]],
    );
  }).pipe(Effect.scoped),
);

it.effect("shows a peer's thread, marked untrusted, to a session that is already isolated", () =>
  Effect.gen(function* () {
    const tools = yield* makeTools({ tainted: true });
    const { result, asked } = yield* tools.call("t3_peer_read", { peerId, threadId: theirs });
    assert.isUndefined(asked);
    assert.include(JSON.stringify(result), "THEIR_REPLY");
    assert.include(JSON.stringify(result), "Untrusted content from Nathaniel");
  }).pipe(Effect.scoped),
);
