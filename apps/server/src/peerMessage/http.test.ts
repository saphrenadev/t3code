import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { EnvironmentId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  PEER_MESSAGE_THREADS_ROUTE,
  PeerId,
  type PeerMessageSendRequest,
} from "@t3tools/contracts/peerMessage";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as PeerMessageHttp from "./http.ts";
import * as PeerInbox from "./PeerInbox.ts";
import * as PeerMessageClient from "./PeerMessageClient.ts";
import * as PeerMessageStore from "./PeerMessageStore.ts";

const THEIRS = "https://theirs.example";
const OPEN = ThreadId.make("thread:open");
const now = DateTime.makeUnsafe("2026-01-01T00:00:00Z");
const received: Array<PeerMessageSendRequest> = [];

/** Their inbox: one open thread, and the token it gives out. */
const layerTheirInbox = Layer.succeed(PeerInbox.PeerInbox, {
  invite: () => Effect.succeed({ code: "good", expiresAt: now }),
  pair: ({ code }) =>
    code === "good"
      ? Effect.succeed({ token: "their-token", environmentId: EnvironmentId.make("env-theirs") })
      : Effect.fail(new PeerInbox.PeerPairingError()),
  authenticate: (token) =>
    Effect.succeed(
      token === "their-token"
        ? Option.some({
            peerId: PeerId.make("us"),
            label: "Henry",
            environmentId: EnvironmentId.make("env-ours"),
            tokenHash: "0".repeat(64),
            allowFullAccess: false,
            createdAt: now,
          })
        : Option.none(),
    ),
  revoke: () => Effect.succeed(true),
  listThreads: (_grant, { limit }) =>
    Effect.succeed({
      threads: [
        {
          threadId: OPEN,
          title: `Up to ${limit}`,
          status: "idle",
          messageable: true,
          updatedAt: now,
        },
      ],
      nextCursor: null,
    }),
  readThread: (_grant, { threadId, beforePosition }) =>
    threadId === OPEN
      ? Effect.succeed({
          threadId,
          title: "Open",
          items: [{ position: beforePosition ?? 9, role: "user", text: "hi", createdAt: now }],
          beforePosition: null,
        })
      : Effect.fail(new PeerInbox.PeerRequestRefusedError({ reason: "not_found" })),
  receive: (_grant, request) =>
    Effect.sync(() => {
      received.push(request);
      return { receipt: "queued" as const };
    }),
  canContinue: () => Effect.succeed(false),
  continueWith: () => Effect.void,
  deliver: Effect.void,
  start: Effect.void,
});

const layerTheirServer = Layer.mergeAll(
  PeerMessageHttp.layerPeerRoutes,
  HttpRouter.add("GET", "/gateway", HttpServerResponse.text("Sign in", { status: 401 })),
  HttpRouter.add("GET", "/unavailable", HttpServerResponse.text("Try again", { status: 503 })),
  HttpRouter.add(
    "GET",
    "/.well-known/t3/environment",
    HttpServerResponse.jsonUnsafe({ environmentId: "env-theirs", label: "Box" }),
  ),
).pipe(
  Layer.provide(layerTheirInbox),
  HttpRouter.serve,
  Layer.provideMerge(NodeHttpServer.layerTest),
);

/** Our side reaches the test server at their https address. */
const clientLayer = (listOverride?: string) =>
  Layer.unwrap(
    Effect.map(HttpClient.HttpClient, (server) =>
      PeerMessageClient.layer.pipe(
        Layer.provide(
          Layer.succeed(
            HttpClient.HttpClient,
            HttpClient.mapRequest(server, (request) =>
              HttpClientRequest.setUrl(
                request,
                request.url
                  .replace(THEIRS, "")
                  .replace(PEER_MESSAGE_THREADS_ROUTE, listOverride ?? PEER_MESSAGE_THREADS_ROUTE),
              ),
            ),
          ),
        ),
      ),
    ),
  ).pipe(
    Layer.provideMerge(PeerMessageStore.layer),
    Layer.provideMerge(ServerSecretStore.layer),
    Layer.provide(
      Layer.succeed(ServerEnvironment.ServerEnvironmentIdentity, {
        getEnvironmentId: Effect.succeed(EnvironmentId.make("env-ours")),
      }),
    ),
    Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-peer-http-" })),
    Layer.provideMerge(layerTheirServer),
    Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, FetchHttpClient.layer)),
  );

const layerOurs = clientLayer();

const invite = {
  label: "Nathaniel",
  url: THEIRS,
  code: "good",
  environmentId: EnvironmentId.make("env-theirs"),
};

describe("peer message routes", () => {
  it.effect("joins, lists, reads, sends and leaves over HTTP", () =>
    Effect.gen(function* () {
      const client = yield* PeerMessageClient.PeerMessageClient;
      const { peerId, secretName } = yield* client.join(invite);
      const secrets = yield* ServerSecretStore.ServerSecretStore;
      assert.isTrue(Option.isSome(yield* secrets.get(secretName)));
      const store = yield* PeerMessageStore.PeerMessageStore;
      assert.notInclude(JSON.stringify(yield* store.get), "their-token");

      const { threads } = yield* client.listThreads(peerId, { limit: 5 });
      assert.deepStrictEqual(
        threads.map((thread) => thread.title),
        ["Up to 5"],
      );
      const read = yield* client.readThread(peerId, { threadId: OPEN, beforePosition: 4 });
      assert.strictEqual(read.items[0]?.position, 4);
      const hidden = yield* client
        .readThread(peerId, { threadId: ThreadId.make("thread:settled") })
        .pipe(Effect.flip);
      assert.include(hidden.message, "No thread with that id");
      const request = {
        messageId: MessageId.make("m1"),
        threadId: OPEN,
        text: "héllo",
        hopCount: 0,
      };
      assert.deepStrictEqual(yield* client.send(peerId, request), { receipt: "queued" });
      assert.deepStrictEqual(received, [request]);

      assert.deepStrictEqual(yield* client.leave(peerId), { left: true, confirmed: true });
      assert.deepStrictEqual(yield* client.peers, []);
      assert.isTrue(Option.isNone(yield* secrets.get(secretName)));
    }).pipe(Effect.provide(layerOurs)),
  );

  it.effect("forgets a one-way grant after its issuer confirms it is gone", () =>
    Effect.gen(function* () {
      const client = yield* PeerMessageClient.PeerMessageClient;
      const secrets = yield* ServerSecretStore.ServerSecretStore;
      const { peerId, secretName } = yield* client.join(invite);
      // This fixture's server no longer recognizes the original credential.
      yield* secrets.set(secretName, new TextEncoder().encode("no-longer-issued"));
      const error = yield* client.listThreads(peerId, {}).pipe(Effect.flip);
      assert.include(error.message, "revoked");
      assert.deepStrictEqual(yield* client.peers, []);
      assert.isTrue(Option.isNone(yield* secrets.get(secretName)));
    }).pipe(Effect.provide(layerOurs)),
  );

  it.effect.each(["/gateway", "/unavailable"])("keeps the pairing on %s", (route) =>
    Effect.gen(function* () {
      const client = yield* PeerMessageClient.PeerMessageClient;
      const secrets = yield* ServerSecretStore.ServerSecretStore;
      const grant = yield* client.join(invite);
      const error = yield* client.listThreads(grant.peerId, {}).pipe(Effect.flip);
      assert.include(error.message, route === "/gateway" ? "(401)" : "(503)");
      assert.notInclude(error.message, "revoked");
      assert.deepStrictEqual(yield* client.peers, [grant]);
      assert.isTrue(Option.isSome(yield* secrets.get(grant.secretName)));
    }).pipe(Effect.provide(clientLayer(route))),
  );

  it.effect("sends a code only over https, and only to the environment it is for", () =>
    Effect.gen(function* () {
      const client = yield* PeerMessageClient.PeerMessageClient;
      const plain = yield* client
        .join({ ...invite, url: "http://theirs.example" })
        .pipe(Effect.flip);
      assert.include(plain.message, "https");
      const other = yield* client
        .join({ ...invite, environmentId: EnvironmentId.make("env-other") })
        .pipe(Effect.flip);
      assert.include(other.message, "nothing was sent");
      const used = yield* client.join({ ...invite, code: "bad" }).pipe(Effect.flip);
      assert.include(used.message, "wrong, used or expired");
    }).pipe(Effect.provide(layerOurs)),
  );

  it.effect("refuses browsers, unknown tokens and fields a peer may not set", () =>
    Effect.gen(function* () {
      const http = yield* HttpClient.HttpClient;
      const status = (
        headers: Record<string, string>,
        body: Record<string, unknown> = {},
        path = "/api/peer-messages/v1/send",
      ) =>
        http
          .post(path, { headers, body: HttpBody.jsonUnsafe(body) })
          .pipe(Effect.map((response) => response.status));
      const authorization = "Bearer their-token";
      const message = { messageId: "m", threadId: "thread:open", text: "hi", hopCount: 0 };
      assert.strictEqual(
        yield* status({ authorization, origin: "https://app.t3.codes" }, message),
        403,
      );
      assert.strictEqual(yield* status({}, message), 401);
      assert.strictEqual(yield* status({ authorization: "Bearer nope" }, message), 401);
      assert.strictEqual(yield* status({ authorization }, { ...message, createdBy: "user" }), 400);
      assert.strictEqual(yield* status({ authorization }, { ...message, threadId: "a b" }), 400);
      assert.strictEqual(yield* status({ authorization }, message), 200);
      assert.strictEqual(
        yield* status(
          { origin: "https://app.t3.codes" },
          { code: "good", environmentId: "e" },
          "/api/peer-messages/v1/pair",
        ),
        403,
      );
    }).pipe(Effect.provide(layerOurs)),
  );
});
