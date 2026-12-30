import { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { NodeId } from "@t3tools/contracts/baseSchemas";
import { assert, describe, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { isPeerReadable, type PeerVisibilityRecords } from "./peerVisibility.ts";

type Thread = PeerVisibilityRecords["thread"];
const id = (name: string) => ThreadId.make(name);
const at = DateTime.makeUnsafe("2026-12-29T00:00:00Z");
const root: Thread["lineage"] = {
  parentThreadId: null,
  relationshipToParent: null,
  rootThreadId: id("root"),
};
const thread = (name: string, patch: Partial<Thread> = {}): Thread => ({
  id: id(name),
  deletedAt: null,
  archivedAt: null,
  settledAt: null,
  settledOverride: null,
  lineage: root,
  forkedFrom: null,
  ...patch,
});
const forkOf = (source: string): Partial<Thread> => ({
  lineage: { ...root, parentThreadId: id(source), relationshipToParent: "fork" },
  forkedFrom: { type: "run", threadId: id(source), runId: RunId.make("run") },
});
const readable = (
  threads: ReadonlyArray<Thread>,
  transfers: PeerVisibilityRecords["contextTransfers"] = [],
) =>
  isPeerReadable(id("t"), (threadId) => {
    const found = threads.find((candidate) => candidate.id === threadId);
    return Effect.succeed(
      found === undefined
        ? null
        : {
            thread: found,
            contextTransfers: transfers.filter((each) => each.targetThreadId === threadId),
          },
    );
  });

const closed: Record<string, Partial<Thread>> = {
  settled: { settledAt: at },
  "settled by hand": { settledOverride: "settled" },
  archived: { archivedAt: at },
  deleted: { deletedAt: at },
  moved: { movedFrom: { environmentId: "e" as never, threadId: id("x") } },
  imported: { historyOrigin: "v1_import" },
};

describe("isPeerReadable", () => {
  it.effect("shows an open thread and an open fork of one", () =>
    Effect.gen(function* () {
      assert.isTrue(yield* readable([thread("t")]));
      assert.isTrue(yield* readable([thread("t", { settledOverride: "active" })]));
      assert.isTrue(yield* readable([thread("t", forkOf("p")), thread("p")]));
    }),
  );

  it.effect.each(Object.entries(closed))(
    "hides a thread that is %s, and everything that carries its text",
    ([, patch]) =>
      Effect.gen(function* () {
        assert.isFalse(yield* readable([thread("t", patch)]));
        const parent = thread("p", patch);
        assert.isFalse(yield* readable([thread("t", forkOf("p")), parent]));
        assert.isFalse(
          yield* readable([thread("t", forkOf("m")), thread("m", forkOf("p")), parent]),
        );
        assert.isFalse(
          yield* readable([
            thread("t", { lineage: { ...root, sideChatContextThreadId: id("p") } }),
            parent,
          ]),
        );
        assert.isFalse(
          yield* readable(
            [thread("t"), parent],
            [{ type: "merge_back", sourceThreadId: id("p"), targetThreadId: id("t") }],
          ),
        );
      }),
  );

  it.effect("hides subagents, side chats, workflow steps and delegated tasks", () =>
    Effect.gen(function* () {
      const inside = (lineage: Partial<Thread["lineage"]>) =>
        readable([
          thread("t", { lineage: { ...root, parentThreadId: id("p"), ...lineage } }),
          thread("p"),
        ]);
      assert.isFalse(yield* inside({ relationshipToParent: "subagent" }));
      assert.isFalse(yield* inside({ sideChat: true }));
      assert.isFalse(yield* inside({ workflowStep: true }));
      assert.isFalse(
        yield* readable([
          thread("t", {
            delegatedFrom: { environmentId: "e" as never, threadId: id("x"), title: "x" },
          }),
        ]),
      );
    }),
  );

  it.effect("hides a thread whose source is missing, unreadable or unknown", () =>
    Effect.gen(function* () {
      assert.isFalse(yield* readable([]));
      assert.isFalse(yield* readable([thread("t", forkOf("gone"))]));
      assert.isFalse(
        yield* readable([thread("t", { forkedFrom: { type: "node", nodeId: NodeId.make("n") } })]),
      );
      assert.isFalse(yield* isPeerReadable(id("t"), () => Effect.fail("read failed")));
    }),
  );

  it.effect("ends when a fork was merged back into its source", () =>
    Effect.gen(function* () {
      const loop = [
        { type: "merge_back", sourceThreadId: id("f"), targetThreadId: id("t") } as const,
      ];
      assert.isTrue(yield* readable([thread("t"), thread("f", forkOf("t"))], loop));
      assert.isFalse(
        yield* readable([thread("t"), thread("f", { ...forkOf("t"), settledAt: at })], loop),
      );
    }),
  );
});
