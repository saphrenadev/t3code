import { AuthAccessReadScope, AuthAccessWriteScope } from "@t3tools/contracts/auth";
import { NonNegativeInt, PositiveInt } from "@t3tools/contracts/baseSchemas";
import { EnvironmentHttpApi } from "@t3tools/contracts/environmentHttp";
import {
  MAX_PEER_MESSAGE_BYTES,
  PEER_MESSAGE_REVOKED_GRANT_HEADER,
  PEER_MESSAGE_LINK_ROUTE,
  PEER_MESSAGE_PAIR_ROUTE,
  PEER_MESSAGE_SEND_ROUTE,
  PEER_MESSAGE_THREAD_ROUTE,
  PEER_MESSAGE_THREADS_ROUTE,
  PeerMessagePairRequest,
  PeerMessagePairResult,
  type PeerMessageRefusal,
  PeerMessageSendRequest,
  PeerMessageThreadDetail,
  PeerMessageThreadPage,
  PeerThreadRef,
} from "@t3tools/contracts/peerMessage";
import * as ByteSize from "effect/ByteSize";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as HttpIncomingMessage from "effect/http/HttpIncomingMessage";
import * as HttpRouter from "effect/http/HttpRouter";
import type * as HttpServerError from "effect/http/HttpServerError";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";

import {
  annotateEnvironmentRequest,
  failEnvironmentInternal,
  failEnvironmentInvalidRequest,
  requireEnvironmentScope,
} from "../auth/http.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { listPeers, peerSummary } from "./peerGrants.ts";
import * as PeerInbox from "./PeerInbox.ts";
import * as PeerMessageClient from "./PeerMessageClient.ts";
import * as PeerMessageStore from "./PeerMessageStore.ts";

const NO_STORE = { "cache-control": "no-store" };
// JSON may escape each byte of the text into six.
const MAX_BODY_BYTES = 6 * MAX_PEER_MESSAGE_BYTES + 4 * 1024;
const MAX_PAGE = 50;

const STATUS: Record<PeerMessageRefusal, number> = {
  not_found: 404,
  not_messageable: 409,
  hop_limit: 409,
  too_long: 413,
  too_many: 429,
  held: 503,
};

const strict = { onExcessProperty: "error" } as const;
const PageSize = Schema.NumberFromString.pipe(
  Schema.decodeTo(PositiveInt.check(Schema.isLessThanOrEqualTo(MAX_PAGE))),
);
const decodeListParams = Schema.decodeUnknownEffect(
  Schema.Struct({
    cursor: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(512))),
    limit: Schema.optionalKey(PageSize),
  }),
  strict,
);
const decodeReadParams = Schema.decodeUnknownEffect(
  Schema.Struct({
    beforePosition: Schema.optionalKey(
      Schema.NumberFromString.pipe(Schema.decodeTo(NonNegativeInt)),
    ),
    limit: Schema.optionalKey(PageSize),
  }),
  strict,
);
const decodeThreadId = Schema.decodeUnknownEffect(PeerThreadRef);
const decodePair = Schema.decodeUnknownEffect(PeerMessagePairRequest, strict);
const decodeSend = Schema.decodeUnknownEffect(PeerMessageSendRequest, strict);
const encodePair = Schema.encodeEffect(Schema.toCodecJson(PeerMessagePairResult));
const encodeThreads = Schema.encodeEffect(Schema.toCodecJson(PeerMessageThreadPage));
const encodeThread = Schema.encodeEffect(Schema.toCodecJson(PeerMessageThreadDetail));

const refusal = (status: number, error: string) =>
  HttpServerResponse.jsonUnsafe(
    { error },
    { status, headers: status === 503 ? { ...NO_STORE, "retry-after": "5" } : NO_STORE },
  );
const ok = (body: unknown) => HttpServerResponse.jsonUnsafe(body, { headers: NO_STORE });

const readJson = Effect.gen(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  return yield* request.json.pipe(
    Effect.provideService(HttpIncomingMessage.MaxBodySize, ByteSize.bytes(MAX_BODY_BYTES)),
  );
});

const queryParams = Effect.map(HttpServerRequest.HttpServerRequest, (request) =>
  Object.fromEntries(new URLSearchParams(request.url.split("?", 2)[1] ?? "")),
);

/** What a peer's token opens. Its session is no T3 session, so every other route refuses it. */
export const layerPeerRoutes = Layer.unwrap(
  Effect.gen(function* () {
    const inbox = yield* PeerInbox.PeerInbox;

    /** Answers for the peer whose token the request carries. No browser page may use one. */
    const peerRoute = <R>(
      method: "GET" | "POST" | "DELETE",
      path: `/${string}`,
      handle: (
        grant: PeerMessageStore.PeerInboundGrant,
      ) => Effect.Effect<
        HttpServerResponse.HttpServerResponse,
        | PeerInbox.PeerRequestRefusedError
        | PeerInbox.PeerInboxError
        | Schema.SchemaError
        | HttpServerError.HttpServerError,
        R
      >,
    ) =>
      HttpRouter.add(
        method,
        path,
        Effect.gen(function* () {
          const request = yield* HttpServerRequest.HttpServerRequest;
          if (request.headers.origin !== undefined) return refusal(403, "origin_not_allowed");
          const token = /^Bearer ([A-Za-z0-9_-]+)$/i.exec(request.headers.authorization ?? "")?.[1];
          const grant = token === undefined ? Option.none() : yield* inbox.authenticate(token);
          if (Option.isNone(grant)) return refusal(401, "unauthorized");
          return yield* handle(grant.value);
        }).pipe(
          Effect.catchTags({
            PeerRequestRefusedError: ({ reason }) =>
              Effect.succeed(refusal(STATUS[reason], reason)),
            PeerInboxError: () => Effect.succeed(refusal(500, "internal_error")),
            SchemaError: () => Effect.succeed(refusal(400, "invalid_request")),
            HttpServerError: () => Effect.succeed(refusal(400, "invalid_request")),
          }),
        ),
      );

    const pairRoute = HttpRouter.add(
      "POST",
      PEER_MESSAGE_PAIR_ROUTE,
      Effect.gen(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;
        if (request.headers.origin !== undefined) return refusal(403, "origin_not_allowed");
        const body = yield* readJson.pipe(Effect.flatMap(decodePair), Effect.option);
        if (Option.isNone(body)) return refusal(400, "invalid_request");
        return yield* inbox.pair(body.value).pipe(
          Effect.flatMap((paired) => encodePair(paired).pipe(Effect.orDie)),
          Effect.map(ok),
          Effect.catchTags({
            PeerPairingError: () => Effect.succeed(refusal(403, "invalid_code")),
            PeerInboxError: () => Effect.succeed(refusal(500, "internal_error")),
          }),
        );
      }),
    );

    const threadsRoute = peerRoute(
      "GET",
      PEER_MESSAGE_THREADS_ROUTE,
      Effect.fnUntraced(function* (grant) {
        const { cursor, limit } = yield* queryParams.pipe(Effect.flatMap(decodeListParams));
        const page = yield* inbox.listThreads(grant, { cursor, limit: limit ?? MAX_PAGE });
        return ok(yield* encodeThreads(page).pipe(Effect.orDie));
      }),
    );

    const threadRoute = peerRoute(
      "GET",
      PEER_MESSAGE_THREAD_ROUTE,
      Effect.fnUntraced(function* (grant) {
        const params = yield* queryParams.pipe(Effect.flatMap(decodeReadParams));
        const threadId = yield* decodeThreadId((yield* HttpRouter.params).threadId);
        const thread = yield* inbox.readThread(grant, {
          threadId,
          beforePosition: params.beforePosition,
          limit: params.limit ?? MAX_PAGE,
        });
        return ok(yield* encodeThread(thread).pipe(Effect.orDie));
      }),
    );

    const sendRoute = peerRoute(
      "POST",
      PEER_MESSAGE_SEND_ROUTE,
      Effect.fnUntraced(function* (grant) {
        const request = yield* readJson.pipe(Effect.flatMap(decodeSend));
        return ok(yield* inbox.receive(grant, request));
      }),
    );

    const linkRoute = peerRoute(
      "DELETE",
      PEER_MESSAGE_LINK_ROUTE,
      Effect.fnUntraced(function* (grant) {
        const { headers } = yield* HttpServerRequest.HttpServerRequest;
        yield* inbox.revoke(grant.peerId, grant, headers[PEER_MESSAGE_REVOKED_GRANT_HEADER]);
        return ok({ revoked: true });
      }),
    );

    return Layer.mergeAll(pairRoute, threadsRoute, threadRoute, sendRoute, linkRoute);
  }),
);

/** `t3 peer`, for the person at this machine. */
export const layerAdmin = HttpApiBuilder.group(
  EnvironmentHttpApi,
  "peerMessages",
  Effect.fnUntraced(function* (handlers) {
    const inbox = yield* PeerInbox.PeerInbox;
    const client = yield* PeerMessageClient.PeerMessageClient;
    const store = yield* PeerMessageStore.PeerMessageStore;
    const environment = yield* ServerEnvironment.ServerEnvironment;
    const internal = (cause: unknown) => failEnvironmentInternal("internal_error", cause);
    const refused = (error: PeerMessageClient.PeerMessageClientError) =>
      failEnvironmentInvalidRequest("peer_refused", error.message);
    return handlers
      .handle(
        "invite",
        Effect.fn("environment.peerMessages.invite")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.identifier);
          yield* requireEnvironmentScope(AuthAccessWriteScope);
          const invite = yield* inbox.invite(args.payload).pipe(Effect.catch(internal));
          return { ...invite, environmentId: yield* environment.getEnvironmentId };
        }),
      )
      .handle(
        "join",
        Effect.fn("environment.peerMessages.join")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.identifier);
          yield* requireEnvironmentScope(AuthAccessWriteScope);
          const { peerId } = yield* client.join(args.payload).pipe(Effect.catch(refused));
          const joined = peerSummary(
            yield* store.get.pipe(Effect.catch(internal)),
            peerId,
            yield* DateTime.now,
          );
          return joined ?? (yield* internal("The peer was removed while joining."));
        }),
      )
      .handle(
        "list",
        Effect.fn("environment.peerMessages.list")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.identifier);
          yield* requireEnvironmentScope(AuthAccessReadScope);
          const state = yield* store.get.pipe(Effect.catch(internal));
          return listPeers(state, yield* DateTime.now);
        }),
      )
      .handle(
        "revoke",
        Effect.fn("environment.peerMessages.revoke")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.identifier);
          yield* requireEnvironmentScope(AuthAccessWriteScope);
          const { peerId } = args.payload;
          const { left, confirmed } = yield* client.leave(peerId).pipe(Effect.catch(refused));
          return { revoked: left, unconfirmed: !confirmed };
        }),
      );
  }),
);
