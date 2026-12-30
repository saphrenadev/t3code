import { SEND_TO_USER_TOOL_NAME } from "@t3tools/shared/toolOutput";
import * as Effect from "effect/Effect";

import type { PeerMessageState } from "../peerMessage/PeerMessageStore.ts";
import * as PeerMessageStore from "../peerMessage/PeerMessageStore.ts";
import { activeTaint } from "../peerMessage/peerTaint.ts";
import type { McpThreadCaller } from "./McpInvocationContext.ts";

const PEER_TOOLS: ReadonlySet<string> = new Set(["t3_peer_list", "t3_peer_read", "t3_peer_send"]);

/** All a thread may use of T3 Code's tools while its session holds another person's text. */
const ISOLATED_TOOLS: ReadonlySet<string> = new Set([
  ...PEER_TOOLS,
  SEND_TO_USER_TOOL_NAME,
  "t3_submit_output",
  // Search applies the same check to each candidate. The proxy checks its target before dispatch.
  "tool_search",
  "tool_call",
]);

/**
 * Whether the calling thread may use what it asks for: a tool to list or call, or anything else
 * by its MCP method. A record that cannot be read may name any thread, so it allows nothing.
 */
export const isAllowedByPeerIsolation = (
  state: PeerMessageState | "off" | "unreadable",
  thread: Pick<McpThreadCaller, "threadId"> | undefined,
  { method, target }: { readonly method: string; readonly target: string },
) => {
  const isTool = method === "tools/list" || method === "tools/call";
  const isPeerTool = isTool && PEER_TOOLS.has(target);
  if (state === "off") return !isPeerTool;
  if (thread === undefined) return !isPeerTool;
  if (state === "unreadable") return false;
  if (isPeerTool) return state.outbound.length > 0;
  return activeTaint(state, thread.threadId) === null || (isTool && ISOLATED_TOOLS.has(target));
};

export const readPeerState = (store: PeerMessageStore.PeerMessageStoreShape) =>
  store.get.pipe(
    Effect.catch(({ operation }) =>
      Effect.succeed(operation === "disabled" ? ("off" as const) : ("unreadable" as const)),
    ),
  );

/** Whether a thread's session holds another person's text, or may. */
export const isPeerIsolated = Effect.fn("peerToolIsolation.isPeerIsolated")(function* (
  thread: Pick<McpThreadCaller, "threadId">,
) {
  const state = yield* readPeerState(yield* PeerMessageStore.PeerMessageStore);
  return (
    state === "unreadable" || (state !== "off" && activeTaint(state, thread.threadId) !== null)
  );
});
