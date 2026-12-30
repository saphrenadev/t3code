import { assert, describe, it } from "@effect/vitest";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { PeerId } from "@t3tools/contracts/peerMessage";
import * as DateTime from "effect/DateTime";

import type { PeerMessageState } from "../peerMessage/PeerMessageStore.ts";
import { isAllowedByPeerIsolation } from "./peerToolIsolation.ts";

const at = DateTime.makeUnsafe("2026-01-01T00:00:00Z");
const peer = { peerId: PeerId.make("p"), label: "Nathaniel" };
const isolated = { threadId: ThreadId.make("isolated") };
const ordinary = { threadId: ThreadId.make("ordinary") };
const state: PeerMessageState = {
  version: 1,
  revision: 0,
  invites: [],
  inbound: [],
  outbound: [
    {
      ...peer,
      environmentId: EnvironmentId.make("e"),
      url: "https://theirs.example",
      secretName: "s",
      createdAt: at,
    },
  ],
  queue: [],
  quarantined: [],
  threads: {
    [isolated.threadId]: {
      active: { ...peer, hopCount: 0, since: at },
      runIds: [],
      peerRunIds: [],
      itemIds: [],
      releasedItemIds: [],
    },
  },
};
const call = (target: string) => ({ method: "tools/call", target });

describe("isAllowedByPeerIsolation", () => {
  it("leaves an isolated thread only the tools that cannot reach this user's things", () => {
    const allowed = ["t3_peer_list", "t3_peer_read", "t3_peer_send", "send_to_user"];
    for (const tool of [...allowed, "t3_submit_output", "tool_call", "tool_search"]) {
      assert.isTrue(isAllowedByPeerIsolation(state, isolated, call(tool)), tool);
    }
    for (const tool of [
      "t3_thread_read",
      "t3_thread_list",
      "delegate_task",
      "request_secret",
      "some_future_tool",
    ]) {
      assert.isFalse(isAllowedByPeerIsolation(state, isolated, call(tool)), tool);
      assert.isTrue(isAllowedByPeerIsolation(state, ordinary, call(tool)), tool);
    }
    const resource = { method: "resources/read", target: "send_to_user" };
    assert.isFalse(isAllowedByPeerIsolation(state, isolated, resource));
  });

  it("offers the peer tools only to threads, and only with someone to reach", () => {
    assert.isFalse(isAllowedByPeerIsolation(state, undefined, call("t3_peer_send")));
    assert.isFalse(
      isAllowedByPeerIsolation({ ...state, outbound: [] }, ordinary, call("t3_peer_send")),
    );
    assert.isFalse(isAllowedByPeerIsolation("off", ordinary, call("t3_peer_send")));
    assert.isTrue(isAllowedByPeerIsolation("off", ordinary, call("t3_thread_read")));
  });

  it("allows a thread nothing while the record cannot be read", () => {
    assert.isFalse(isAllowedByPeerIsolation("unreadable", ordinary, call("t3_thread_read")));
    assert.isTrue(isAllowedByPeerIsolation("unreadable", undefined, call("t3_thread_read")));
  });
});
