import type { RunId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";

type HistoryRow = { readonly runId?: RunId | null } & (
  | Pick<OrchestrationV2ConversationMessage, "role" | "linkedSender">
  | Pick<OrchestrationV2TurnItem, "type">
  | { readonly unread: true }
  | { readonly skipped: true }
);

/** Items only an agent that got the run's prompt can have written. */
const AGENT_ITEMS = new Set<OrchestrationV2TurnItem["type"]>([
  "assistant_message",
  "reasoning",
  "proposed_plan",
  "todo_list",
  "file_change",
  "command_execution",
  "file_search",
  "web_search",
  "dynamic_tool",
  "subagent",
]);

const isPeerMessage = (row: HistoryRow) =>
  "linkedSender" in row &&
  row.linkedSender?.peerOwner !== undefined &&
  // An imported message has no run here. Never apply its receipt to a new run.
  !(row.runId === null && row.linkedSender.peerOwner.answeredBeforeMove === true);

export const isAgentWork = (row: HistoryRow) =>
  ("role" in row && row.role === "assistant") || ("type" in row && AGENT_ITEMS.has(row.type));

/**
 * Whether a row is a peer's message that no agent answered, given the runs one did work in. The
 * provider may have dropped it, and later history would then hand it to the owner's own turn,
 * which is not isolated.
 */
export const isUnreadPeerMessage = (row: HistoryRow, answered: ReadonlySet<RunId | null>) =>
  isPeerMessage(row) && !(row.runId != null && answered.has(row.runId));

/** Leaves out every turn a peer's message started and no agent answered, its error included. */
export const withoutUnreadPeerMessages = <Row extends HistoryRow>(
  rows: ReadonlyArray<Row>,
): ReadonlyArray<Row> => {
  if (!rows.some(isPeerMessage)) return rows;
  const answered = new Set(rows.filter(isAgentWork).map((row) => row.runId ?? null));
  const unread = new Set(
    rows.filter((row) => isUnreadPeerMessage(row, answered)).map((row) => row.runId ?? null),
  );
  return rows.filter(
    (row) => !isUnreadPeerMessage(row, answered) && (row.runId == null || !unread.has(row.runId)),
  );
};
