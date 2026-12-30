import {
  EnvironmentId,
  type ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts/baseSchemas";
import {
  PEER_MESSAGE_LINK_ROUTE,
  PEER_MESSAGE_REVOKED_GRANT_HEADER,
  PEER_MESSAGE_PAIR_ROUTE,
  PEER_MESSAGE_SEND_ROUTE,
  PEER_MESSAGE_THREADS_ROUTE,
  PeerId,
  type PeerJoinInput,
  PeerMessagePairResult,
  PeerMessageRefusal,
  PeerMessageSendResult,
  type PeerMessageSendRequest,
  PeerMessageThreadDetail,
  PeerMessageThreadPage,
} from "@t3tools/contracts/peerMessage";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { collectUint8StreamText } from "@t3tools/provider-core/server/collectStreamText";
import { currentGrant, unexpired, withdrawGrants } from "./peerGrants.ts";
import * as PeerMessageStore from "./PeerMessageStore.ts";

const REQUEST_TIMEOUT = Duration.seconds(15);
const MAX_RESPONSE_BYTES = 4 * 1024 * 1024;

const REFUSALS: Record<PeerMessageRefusal, string> = {
  not_found: "No thread with that id is open to us there.",
  not_messageable:
    "That thread takes no messages from us: only Claude and Codex threads that ask before running commands do.",
  hop_limit: "This is already an answer to an answer, so it was not delivered.",
  too_long: "The message is too long.",
  too_many: "Too many messages are waiting there. Try again later.",
  held: "That T3 Code is updating. Try again in a minute.",
};

export class PeerMessageClientError extends Schema.TaggedError<PeerMessageClientError>()(
  "PeerMessageClientError",
  { detail: Schema.String, cause: Schema.optionalKey(Schema.Defect()) },
) {
  override get message(): string {
    return this.detail;
  }
}

const fail = (detail: string) => new PeerMessageClientError({ detail });

/** Reads and messages the threads that other people opened to this environment. */
export class PeerMessageClient extends Context.Service<
  PeerMessageClient,
  {
    /** Trades a one-time code for access to someone else's environment. */
    readonly join: (
      input: PeerJoinInput,
    ) => Effect.Effect<PeerMessageStore.PeerOutboundGrant, PeerMessageClientError>;
    readonly peers: Effect.Effect<
      ReadonlyArray<PeerMessageStore.PeerOutboundGrant>,
      PeerMessageClientError
    >;
    readonly listThreads: (
      peerId: PeerId,
      page: { readonly cursor?: string | undefined; readonly limit?: number | undefined },
    ) => Effect.Effect<PeerMessageThreadPage, PeerMessageClientError>;
    readonly readThread: (
      peerId: PeerId,
      input: {
        readonly threadId: ThreadId;
        readonly beforePosition?: number | undefined;
        readonly limit?: number | undefined;
      },
    ) => Effect.Effect<PeerMessageThreadDetail, PeerMessageClientError>;
    readonly send: (
      peerId: PeerId,
      request: PeerMessageSendRequest,
    ) => Effect.Effect<PeerMessageSendResult, PeerMessageClientError>;
    /** Removes both local grants before notifying the other server. */
    readonly leave: (
      peerId: PeerId,
    ) => Effect.Effect<
      { readonly left: boolean; readonly confirmed: boolean },
      PeerMessageClientError
    >;
  }
>()("t3/peerMessage/PeerMessageClient") {}

const decodeDescriptor = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Struct({ environmentId: EnvironmentId })),
);
const decodeUnauthorized = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ error: Schema.Literal("unauthorized") })),
);
const decodeRefusal = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ error: PeerMessageRefusal })),
);

const httpsOrigin = (url: string) => {
  const parsed = URL.parse(url);
  return parsed?.protocol === "https:"
    ? Effect.succeed(parsed.origin)
    : Effect.fail(fail("The other T3 Code must have an https address."));
};

const query = (values: Record<string, string | number | undefined>) =>
  Object.fromEntries(
    Object.entries(values).flatMap(([key, value]) =>
      value === undefined ? [] : [[key, String(value)]],
    ),
  );

const decodePaired = Schema.decodeEffect(
  Schema.fromJsonString(Schema.toCodecJson(PeerMessagePairResult)),
);
const decodeThreads = Schema.decodeEffect(
  Schema.fromJsonString(Schema.toCodecJson(PeerMessageThreadPage)),
);
const decodeThread = Schema.decodeEffect(
  Schema.fromJsonString(Schema.toCodecJson(PeerMessageThreadDetail)),
);
const decodeSent = Schema.decodeEffect(Schema.fromJsonString(PeerMessageSendResult));

const answer = <A>(
  decode: (text: string) => Effect.Effect<A, Schema.SchemaError>,
  { status, text }: { readonly status: number; readonly text: string },
) => {
  if (status >= 200 && status < 300) {
    return decode(text).pipe(
      Effect.mapError(() => fail("The other T3 Code answered with something unreadable.")),
    );
  }
  const refusal = decodeRefusal(text);
  if (Option.isSome(refusal)) return Effect.fail(fail(REFUSALS[refusal.value.error]));
  return Effect.fail(
    fail(
      status === 401 && Option.isSome(decodeUnauthorized(text))
        ? "Our access there was revoked. Ask for a new invite."
        : `The other T3 Code refused the request (${status}).`,
    ),
  );
};

const make = Effect.gen(function* () {
  const store = yield* PeerMessageStore.PeerMessageStore;
  const secrets = yield* ServerSecretStore.ServerSecretStore;
  const environment = yield* ServerEnvironment.ServerEnvironmentIdentity;
  const random = yield* SecureRandom.SecureRandom;
  const httpClient = yield* HttpClient.HttpClient;

  const orUnavailable = Effect.mapError(
    (cause: PeerMessageStore.PeerMessageStoreError | ServerSecretStore.SecretStoreError) =>
      new PeerMessageClientError({
        detail: "Peer access could not be read or saved on this machine.",
        cause,
      }),
  );

  const exchange = (request: HttpClientRequest.HttpClientRequest) =>
    httpClient.execute(request).pipe(
      Effect.flatMap((response) =>
        collectUint8StreamText({ stream: response.stream, maxBytes: MAX_RESPONSE_BYTES }).pipe(
          Effect.map(({ text }) => ({ status: response.status, text })),
        ),
      ),
      // A redirect could take the token to another host.
      Effect.provideService(FetchHttpClient.RequestInit, { redirect: "error" }),
      Effect.timeout(REQUEST_TIMEOUT),
      // Never the cause itself: it can carry the request, with its token.
      Effect.mapError((error) => fail(`The other T3 Code did not answer (${error._tag}).`)),
    );

  /** Sends nothing secret until the address proves to be the environment we mean. */
  const verify = Effect.fn("PeerMessageClient.verify")(function* (
    url: string,
    environmentId: EnvironmentId,
  ) {
    const { status, text } = yield* exchange(
      HttpClientRequest.get(`${url}/.well-known/t3/environment`),
    );
    const found =
      status === 200 ? yield* decodeDescriptor(text).pipe(Effect.option) : Option.none();
    if (Option.isNone(found)) return yield* fail("The other T3 Code is not reachable right now.");
    if (found.value.environmentId !== environmentId) {
      return yield* fail("Another T3 Code answers at that address now, so nothing was sent.");
    }
  });

  const outbound = Effect.fn("PeerMessageClient.outbound")(function* (peerId: PeerId) {
    const state = yield* store.get.pipe(orUnavailable);
    const grant = state.outbound.find((each) => each.peerId === peerId);
    if (grant === undefined || !unexpired(grant, yield* DateTime.now))
      return yield* fail("Access is missing or expired. Ask for a new invite.");
    return grant;
  });

  const requireCurrent = Effect.fnUntraced(function* (grant: PeerMessageStore.PeerOutboundGrant) {
    const state = yield* store.get.pipe(orUnavailable);
    if (currentGrant(state.outbound, grant, yield* DateTime.now)?.secretName !== grant.secretName)
      return yield* fail("The pairing changed. List the peers again.");
  });

  const authorized = Effect.fn("PeerMessageClient.authorized")(function* (
    grant: PeerMessageStore.PeerOutboundGrant,
    request: (url: string) => HttpClientRequest.HttpClientRequest,
  ) {
    const token = yield* secrets.get(grant.secretName).pipe(orUnavailable);
    if (Option.isNone(token)) return yield* fail("Our access there is gone. Ask for a new invite.");
    yield* verify(grant.url, grant.environmentId);
    yield* requireCurrent(grant);
    const response = yield* exchange(
      request(grant.url).pipe(HttpClientRequest.bearerToken(new TextDecoder().decode(token.value))),
    );
    yield* requireCurrent(grant);
    // A one-way link cannot notify us. Only the verified peer's own rejection
    // retires this credential. A proxy error or a timeout leaves it intact.
    if (response.status === 401 && Option.isSome(decodeUnauthorized(response.text))) {
      const removed = yield* withdrawGrants(store, grant.peerId, {
        by: "refusal",
        secretName: grant.secretName,
      }).pipe(orUnavailable);
      if (removed.outbound) yield* secrets.remove(removed.outbound.secretName).pipe(orUnavailable);
    }
    return response;
  });

  const join: PeerMessageClient["Service"]["join"] = Effect.fn("PeerMessageClient.join")(
    function* (input) {
      const url = yield* httpsOrigin(input.url);
      const environmentId = yield* environment.getEnvironmentId;
      if (input.environmentId === environmentId) {
        return yield* fail("That invite is from this machine. Run this on the other one.");
      }
      yield* verify(url, input.environmentId);
      const response = yield* exchange(
        HttpClientRequest.post(`${url}${PEER_MESSAGE_PAIR_ROUTE}`).pipe(
          HttpClientRequest.bodyJsonUnsafe({ code: input.code, environmentId }),
        ),
      );
      if (response.status === 403) {
        return yield* fail("That invite is wrong, used or expired. Ask for a new one.");
      }
      const paired = yield* answer(decodePaired, response);
      if (paired.environmentId !== input.environmentId)
        return yield* fail("Another T3 Code answered the invite. Ask for a new invite.");
      const [secretId, newPeerId] = yield* Effect.all([
        random.randomBytes(16),
        random.randomBytes(9),
      ]).pipe(Effect.orDie);
      const secretName = TrimmedNonEmptyString.make(`peer-message-${Base64Url.encode(secretId)}`);
      yield* secrets.set(secretName, new TextEncoder().encode(paired.token)).pipe(orUnavailable);
      const createdAt = yield* DateTime.now;
      const { grant, replaced } = yield* store
        .modify((state) => {
          const known = [...state.inbound, ...state.outbound].find(
            (each) => each.environmentId === input.environmentId,
          );
          const grant: PeerMessageStore.PeerOutboundGrant = {
            // One id per environment, so an answer goes back over the grant in the other direction.
            peerId: known?.peerId ?? PeerId.make(Base64Url.encode(newPeerId)),
            grantId: PeerId.make(Base64Url.encode(newPeerId)),
            ...(paired.grantId === undefined ? {} : { issuedGrantId: paired.grantId }),
            ...(paired.grantExpiresAt === undefined ? {} : { expiresAt: paired.grantExpiresAt }),
            label: input.label,
            environmentId: input.environmentId,
            url: TrimmedNonEmptyString.make(url),
            secretName,
            createdAt,
          };
          const isSame = (each: PeerMessageStore.PeerOutboundGrant) =>
            each.environmentId === input.environmentId;
          return [
            { grant, replaced: state.outbound.filter(isSame) },
            {
              ...state,
              outbound: [...state.outbound.filter((each) => !isSame(each)), grant],
              queue: state.queue.filter(
                (each) => each.kind !== "continuation" || each.owner.peerId !== grant.peerId,
              ),
            },
          ];
        })
        .pipe(orUnavailable);
      yield* Effect.forEach(replaced, (each) => secrets.remove(each.secretName), {
        discard: true,
      }).pipe(Effect.ignore({ log: true }));
      return grant;
    },
  );

  const leave: PeerMessageClient["Service"]["leave"] = Effect.fn("PeerMessageClient.leave")(
    function* (peerId) {
      // End sharing locally even if the other server is slow or offline.
      const { inbound, outbound: grant } = yield* withdrawGrants(store, peerId, {
        by: "owner",
      }).pipe(orUnavailable);
      if (grant === undefined) return { left: inbound !== undefined, confirmed: true };
      const notify = Effect.gen(function* () {
        if (!unexpired(grant, yield* DateTime.now)) return true;
        const token = yield* secrets.get(grant.secretName);
        if (Option.isNone(token)) return false;
        yield* verify(grant.url, grant.environmentId);
        // The bearer identifies the access we are giving up. The receipt identifies
        // the reverse access already revoked here, never a replacement pairing.
        let request = HttpClientRequest.delete(`${grant.url}${PEER_MESSAGE_LINK_ROUTE}`);
        if (inbound?.grantId !== undefined && inbound.environmentId === grant.environmentId) {
          request = HttpClientRequest.setHeader(
            request,
            PEER_MESSAGE_REVOKED_GRANT_HEADER,
            inbound.grantId,
          );
        }
        const { status, text } = yield* exchange(
          HttpClientRequest.bearerToken(request, new TextDecoder().decode(token.value)),
        );
        return status === 200 || (status === 401 && Option.isSome(decodeUnauthorized(text)));
      });
      const confirmed = yield* notify.pipe(
        Effect.orElseSucceed(() => false),
        Effect.ensuring(secrets.remove(grant.secretName).pipe(Effect.ignore({ log: true }))),
      );
      return { left: true, confirmed };
    },
  );

  return PeerMessageClient.of({
    join,
    leave,
    peers: store.get.pipe(
      Effect.zipWith(DateTime.now, ({ outbound }, now) =>
        outbound.filter((grant) => unexpired(grant, now)),
      ),
      orUnavailable,
    ),
    listThreads: Effect.fn("PeerMessageClient.listThreads")(function* (peerId, page) {
      const response = yield* authorized(yield* outbound(peerId), (url) =>
        HttpClientRequest.get(`${url}${PEER_MESSAGE_THREADS_ROUTE}`, {
          urlParams: query({ cursor: page.cursor, limit: page.limit }),
        }),
      );
      return yield* answer(decodeThreads, response);
    }),
    readThread: Effect.fn("PeerMessageClient.readThread")(function* (peerId, input) {
      const { threadId, beforePosition, limit } = input;
      const response = yield* authorized(yield* outbound(peerId), (url) =>
        HttpClientRequest.get(
          `${url}${PEER_MESSAGE_THREADS_ROUTE}/${encodeURIComponent(threadId)}`,
          { urlParams: query({ beforePosition, limit }) },
        ),
      );
      return yield* answer(decodeThread, response);
    }),
    send: Effect.fn("PeerMessageClient.send")(function* (peerId, request) {
      const response = yield* authorized(yield* outbound(peerId), (url) =>
        HttpClientRequest.post(`${url}${PEER_MESSAGE_SEND_ROUTE}`).pipe(
          HttpClientRequest.bodyJsonUnsafe(request),
        ),
      );
      return yield* answer(decodeSent, response);
    }),
  });
});

export const layer = Layer.effect(PeerMessageClient, make);
