import { assert, it } from "@effect/vitest";
import {
  EnvironmentId,
  MessageId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { PeerId } from "@t3tools/contracts/peerMessage";
import * as DateTime from "effect/DateTime";

import { makeMessage, makeTurnItem } from "../../testkit/PersistenceFixtures.ts";
import { withoutUnreadPeerMessages } from "./unreadPeerMessages.ts";

const threadId = ThreadId.make("thread");
const now = DateTime.makeUnsafe("2026-12-29T10:00:00Z");
const linkedSender = {
  environmentId: EnvironmentId.make("peer-owner:n"),
  threadId: ThreadId.make("peer-message:n:x"),
  title: "Nathaniel",
  peerOwner: { peerId: PeerId.make("n"), label: "Nathaniel", hopCount: 0 },
};
const ids = (rows: ReadonlyArray<{ readonly id: string }>) => rows.map(({ id }) => id);

it("keeps a peer's message only when an agent answered it", () => {
  const prompt = (id: string, run: string, fromPeer: boolean) =>
    makeTurnItem(threadId, TurnItemId.make(id), now, {
      type: "user_message",
      messageId: MessageId.make(id),
      createdBy: "agent",
      creationSource: "web",
      inputIntent: "turn_start",
      text: id,
      attachments: [],
      runId: RunId.make(run),
      ...(fromPeer ? { linkedSender } : {}),
    });
  const reply = (run: string) =>
    makeTurnItem(threadId, TurnItemId.make(`reply-${run}`), now, {
      type: "assistant_message",
      messageId: MessageId.make(`reply-${run}`),
      text: "ok",
      streaming: false,
      runId: RunId.make(run),
    });
  const unread = { id: TurnItemId.make("unread"), runId: RunId.make("2"), unread: true as const };
  assert.deepStrictEqual(
    ids(
      withoutUnreadPeerMessages([
        prompt("answered", "1", true),
        reply("1"),
        prompt("dropped", "2", true),
        unread,
        prompt("own", "3", false),
      ]),
    ),
    ["answered", "reply-1", "own"],
  );
});

it("reads stored messages the same way", () => {
  const message = (id: string, run: string, role: "user" | "assistant", fromPeer = false) =>
    makeMessage(threadId, MessageId.make(id), now, {
      role,
      runId: RunId.make(run),
      ...(fromPeer ? { linkedSender } : {}),
    });
  assert.deepStrictEqual(
    ids(
      withoutUnreadPeerMessages([
        message("answered", "1", "user", true),
        message("reply", "1", "assistant"),
        message("dropped", "2", "user", true),
        message("own", "3", "user"),
      ]),
    ),
    ["answered", "reply", "own"],
  );
});

it("a receipt for moved history never vouches for an unanswered new run", () => {
  const prompt = makeMessage(threadId, MessageId.make("moved"), now, {
    role: "user",
    runId: null,
    linkedSender: {
      ...linkedSender,
      peerOwner: { ...linkedSender.peerOwner, answeredBeforeMove: true },
    },
  });
  const again = { ...prompt, id: MessageId.make("new"), runId: RunId.make("new") };
  assert.deepStrictEqual(ids(withoutUnreadPeerMessages([prompt, again])), ["moved"]);
});
