import { NonNegativeInt } from "@t3tools/contracts/baseSchemas";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  MAX_PEER_MESSAGE_BYTES,
  PeerId,
  PeerOwnerLabel,
  PeerThreadRef,
} from "@t3tools/contracts/peerMessage";
import * as Schema from "effect/Schema";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as PeerInbox from "../../../peerMessage/PeerInbox.ts";
import * as PeerMessageClient from "../../../peerMessage/PeerMessageClient.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const dependencies = [
  McpInvocationContext.McpInvocationContext,
  ThreadManagementService.ThreadManagementService,
  PeerInbox.PeerInbox,
  PeerMessageClient.PeerMessageClient,
];

const PeerTarget = PeerId.annotate({ description: "Whose threads, from t3_peer_list." });
const RemoteThread = PeerThreadRef.annotate({ description: "Their thread, from t3_peer_list." });

/** `opened`: what was read arrives as its own turn, so this call returns none of it. */
const PeerReadResult = Schema.Struct({
  status: Schema.Literals(["shown", "opened"]),
  content: Schema.String,
});

const listTool = Tool.make("t3_peer_list", {
  description:
    "List the other people whose agents you can message, or one person's open threads when you pass peerId. Their settled threads are never listed. Reading theirs asks the user first, and the answer may arrive as a new turn in this thread.",
  parameters: Schema.Struct({
    peerId: Schema.optional(PeerTarget),
    cursor: Schema.optional(
      Schema.String.annotate({ description: "nextCursor from the last page." }),
    ),
  }),
  success: Schema.Struct({
    ...PeerReadResult.fields,
    peers: Schema.optional(Schema.Array(Schema.Struct({ peerId: PeerId, name: PeerOwnerLabel }))),
  }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "List other people's threads")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const readTool = Tool.make("t3_peer_read", {
  description:
    "Read the messages in another person's open thread, newest first page. Asks the user first, and the answer may arrive as a new turn in this thread.",
  parameters: Schema.Struct({
    peerId: PeerTarget,
    threadId: RemoteThread,
    beforePosition: Schema.optional(
      NonNegativeInt.annotate({ description: "beforePosition from the last page." }),
    ),
  }),
  success: PeerReadResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "Read another person's thread")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const sendTool = Tool.make("t3_peer_send", {
  description:
    "Send a message to an agent in another person's open thread. The user approves the exact text first. It is delivered once that thread is idle, labelled as from this user's agent, and any answer arrives in this thread later: do not wait for it.",
  parameters: Schema.Struct({
    peerId: PeerTarget,
    threadId: RemoteThread,
    text: Schema.String.check(
      Schema.isMinLength(1),
      Schema.isMaxLength(MAX_PEER_MESSAGE_BYTES),
    ).annotate({
      description: "Plain text. Say everything they need: they cannot see this thread.",
    }),
  }),
  success: Schema.Struct({ status: Schema.Literals(["queued", "duplicate"]) }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "Message another person's agent")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const PeerMessageToolkit = Toolkit.make(listTool, readTool, sendTool);
