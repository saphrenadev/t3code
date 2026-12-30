import { AuthAccessReadScope, AuthAccessWriteScope } from "@t3tools/contracts/auth";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  EnvironmentHttpCommonError,
  EnvironmentRequestInvalidError,
} from "@t3tools/contracts/environmentHttp";
import {
  PeerOwnerLabel,
  type PeerSummary,
  type PeerId,
  type PeerInviteInput,
  type PeerInviteResult,
  type PeerJoinInput,
  type PeerRevokeResult,
} from "@t3tools/contracts/peerMessage";
import * as Console from "effect/Console";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as References from "effect/References";
import * as Schema from "effect/Schema";
import * as Argument from "effect/cli/Argument";
import * as CliError from "effect/cli/CliError";
import * as Command from "effect/cli/Command";
import * as Flag from "effect/cli/Flag";
import * as GlobalFlag from "effect/cli/GlobalFlag";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerConfig from "../config.ts";
import { isProcessAlive, readLiveServerRuntimeState } from "../serverRuntimeState.ts";
import { projectLocationFlags, resolveCliAuthConfig, TtlFromString } from "./config.ts";
import * as RunningServer from "./runningServer.ts";
import { printJson } from "./thread.ts";

const isInvalidRequest = Schema.is(EnvironmentRequestInvalidError);
const isServerAnswer = Schema.is(EnvironmentHttpCommonError);

const userError = (userMessage: string, cause: unknown = userMessage) =>
  new CliError.UserError({ cause, userMessage });

const jsonFlag = Flag.Boolean("json").pipe(
  Flag.withDescription("Emit JSON instead of human-readable output."),
  Flag.withDefault(false),
);
const labelArgument = Argument.String("name").pipe(
  Argument.withSchema(PeerOwnerLabel),
  Argument.withDescription("What to call them here, for example `Nathaniel`."),
);

interface PeerAdmin<E> {
  readonly invite: (input: PeerInviteInput) => Effect.Effect<PeerInviteResult, E>;
  readonly join: (input: PeerJoinInput) => Effect.Effect<PeerSummary, E>;
  readonly list: Effect.Effect<{ readonly peers: ReadonlyArray<PeerSummary> }, E>;
  readonly revoke: (peerId: PeerId) => Effect.Effect<PeerRevokeResult, E>;
}

/** Only a running server or the holder of its ownership lock may change a peer. */
const withPeers = Effect.fn("peer.withPeers")(function* (
  flags: { readonly baseDir: Option.Option<string> },
  run: <E>(
    client: PeerAdmin<E>,
    publicUrl: string | undefined,
  ) => Effect.Effect<void, E | CliError.UserError>,
) {
  const config = yield* resolveCliAuthConfig(flags, yield* GlobalFlag.LogLevel, {
    quietLogs: true,
  });
  const running = yield* readLiveServerRuntimeState(config.serverRuntimeStatePath);
  const connectTunnel = Option.getOrUndefined(running)?.connectTunnel;
  const publicUrl =
    connectTunnel !== undefined && isProcessAlive(connectTunnel.pid)
      ? `https://${connectTunnel.hostname}`
      : undefined;
  return yield* RunningServer.changeState({
    scopes: [AuthAccessReadScope, AuthAccessWriteScope],
    viaServer: ({ peerMessages }) =>
      run(
        {
          invite: (payload) => peerMessages.invite({ headers: {}, payload }),
          join: (payload) => peerMessages.join({ headers: {}, payload }),
          list: peerMessages.list({ headers: {} }),
          revoke: (peerId) => peerMessages.revoke({ headers: {}, payload: { peerId } }),
        },
        publicUrl,
      ),
    locally: Effect.promise(() => import("./peerOffline.ts")).pipe(
      Effect.flatMap(({ offlinePeers }) => offlinePeers),
      Effect.flatMap((client) => run(client, undefined)),
    ),
  }).pipe(
    Effect.mapError((cause) =>
      isInvalidRequest(cause) && cause.detail !== undefined
        ? userError(cause.detail, cause)
        : isServerAnswer(cause)
          ? userError(cause.message, cause)
          : cause,
    ),
    Effect.provide(
      EnvironmentAuth.layerRuntime.pipe(
        Layer.provideMerge(ServerConfig.layer(config)),
        Layer.provide(Layer.succeed(References.MinimumLogLevel, "Error")),
      ),
    ),
  );
});

/** `https://host/#t3-peer=<environment>.<code>`, so nothing secret reaches a server's log. */
const INVITE_PARAM = "t3-peer";
const formatInvite = (url: string, environmentId: string, code: string) =>
  `${new URL(url).origin}/#${INVITE_PARAM}=${encodeURIComponent(environmentId)}.${code}`;

export const parsePeerInvite = (invite: string) => {
  const parsed = URL.parse(invite.trim());
  const match = new RegExp(`^#${INVITE_PARAM}=(.+)\\.([A-Za-z0-9_-]+)$`).exec(parsed?.hash ?? "");
  const [environmentId, code] = [match?.[1], match?.[2]];
  if (
    parsed?.protocol !== "https:" ||
    parsed.username !== "" ||
    parsed.password !== "" ||
    environmentId === undefined ||
    code === undefined
  )
    return undefined;
  try {
    return {
      url: parsed.origin,
      environmentId: EnvironmentId.make(decodeURIComponent(environmentId)),
      code,
    };
  } catch {
    // A damaged URL escape or invalid id is an invalid invite.
    return undefined;
  }
};

const inviteCommand = Command.make("invite", {
  ...projectLocationFlags,
  name: labelArgument,
  url: Flag.String("url").pipe(
    Flag.withDescription("This machine's https address. Defaults to its T3 Connect address."),
    Flag.optional,
  ),
  grantTtl: Flag.String("grant-ttl").pipe(
    Flag.withSchema(TtlFromString),
    Flag.withDescription(
      "End access after this long, for example 1h or 30d. Otherwise it lasts until revoked.",
    ),
    Flag.optional,
  ),
  allowFullAccess: Flag.Boolean("allow-full-access").pipe(
    Flag.withDescription(
      "Also let their agents message threads that run commands without asking. Those threads can read any file here, settled threads included.",
    ),
    Flag.withDefault(false),
  ),
  json: jsonFlag,
}).pipe(
  Command.withDescription(
    "Let someone else's agents read and message your unsettled threads. Prints a one-time invite.",
  ),
  Command.withHandler((flags) =>
    withPeers(
      flags,
      Effect.fnUntraced(function* (client, publicUrl) {
        const url = Option.getOrElse(flags.url, () => publicUrl);
        if (url === undefined || URL.parse(url)?.protocol !== "https:") {
          return yield* userError(
            "They need an https address for this machine. Turn on T3 Connect, or pass --url.",
          );
        }
        const now = yield* DateTime.now;
        const grantExpiresAt = Option.isSome(flags.grantTtl)
          ? DateTime.addDuration(now, flags.grantTtl.value)
          : undefined;
        if (grantExpiresAt !== undefined && !DateTime.isGreaterThan(grantExpiresAt, now))
          return yield* userError("Use a positive duration for --grant-ttl.");
        const invite = yield* client.invite({
          label: flags.name,
          allowFullAccess: flags.allowFullAccess,
          ...(grantExpiresAt === undefined ? {} : { grantExpiresAt }),
        });
        const link = formatInvite(url, invite.environmentId, invite.code);
        const expiresAt = DateTime.formatIso(invite.expiresAt);
        yield* flags.json
          ? printJson({ invite: link, expiresAt, grantExpiresAt })
          : Console.log(
              `Send this to ${flags.name}. It works once, until ${expiresAt}.${grantExpiresAt === undefined ? "" : ` Access ends at ${DateTime.formatIso(grantExpiresAt)}.`}\n\n  t3 peer join '${link}' INVITER_NAME`,
            );
      }),
    ),
  ),
);

const joinCommand = Command.make("join", {
  ...projectLocationFlags,
  invite: Argument.String("invite").pipe(
    Argument.withDescription("The invite they sent, in quotes."),
  ),
  name: labelArgument,
  json: jsonFlag,
}).pipe(
  Command.withDescription("Let your agents read and message someone else's unsettled threads."),
  Command.withHandler((flags) =>
    withPeers(
      flags,
      Effect.fnUntraced(function* (client) {
        const invite = parsePeerInvite(flags.invite);
        if (invite === undefined) {
          return yield* userError("That is not a peer invite. Copy the whole link, in quotes.");
        }
        const joined = yield* client.join({ ...invite, label: flags.name });
        yield* flags.json
          ? printJson(joined)
          : Console.log(`✓ Your agents can now message ${joined.label}'s unsettled threads.`);
      }),
    ),
  ),
);

const describePeer = (peer: PeerSummary) =>
  [
    `${peer.label} (${peer.peerId})`,
    `  They can message your threads: ${peer.canReachHere ? (peer.allowFullAccess ? "yes, full access ones too" : "yes") : "no"}`,
    ...(peer.grantExpiresAt === undefined
      ? []
      : [`  Their access expires at ${DateTime.formatIso(peer.grantExpiresAt)}`]),
    `  You can message theirs: ${peer.url === null ? "no" : `yes, at ${peer.url}`}`,
    ...(peer.outboundExpiresAt === undefined
      ? []
      : [`  Your access expires at ${DateTime.formatIso(peer.outboundExpiresAt)}`]),
  ].join("\n");

const listCommand = Command.make("list", { ...projectLocationFlags, json: jsonFlag }).pipe(
  Command.withDescription("List the people whose agents you share threads with."),
  Command.withHandler((flags) =>
    withPeers(
      flags,
      Effect.fnUntraced(function* (client) {
        const { peers } = yield* client.list;
        yield* flags.json
          ? printJson({ peers })
          : Console.log(peers.length === 0 ? "No peers." : peers.map(describePeer).join("\n"));
      }),
    ),
  ),
);

const revokeCommand = Command.make("revoke", {
  ...projectLocationFlags,
  peer: Argument.String("peer").pipe(
    Argument.withDescription("Their name or id, from `t3 peer list`."),
  ),
  json: jsonFlag,
}).pipe(
  Command.withDescription("End sharing with someone, in both directions."),
  Command.withHandler((flags) =>
    withPeers(
      flags,
      Effect.fnUntraced(function* (client) {
        const { peers } = yield* client.list;
        const found = peers.filter(
          (each) => each.peerId === flags.peer || each.label === flags.peer,
        );
        const [peer] = found;
        if (peer === undefined || found.length > 1) {
          return yield* userError(
            peer === undefined
              ? `No peer is called '${flags.peer}'.`
              : `More than one peer is called '${flags.peer}'. Use an id from \`t3 peer list\`.`,
          );
        }
        const result = yield* client.revoke(peer.peerId);
        yield* flags.json
          ? printJson(result)
          : Console.log(
              `✓ Revoked ${peer.label}.${result.unconfirmed ? " Their machine did not answer, so ask them to revoke you too." : ""}`,
            );
      }),
    ),
  ),
);

const quarantineCommand = Command.make("quarantine", {
  offline: Flag.Boolean("offline").pipe(
    Flag.withDescription(
      "Require the local T3 Code service to be stopped. This is always enforced.",
    ),
    Flag.withDefault(true),
  ),
  ...projectLocationFlags,
  json: jsonFlag,
}).pipe(
  Command.withDescription(
    "Archive threads that still hold someone else's message, before installing a T3 Code without peer messages. Needs T3 Code stopped. They come back with this version.",
  ),
  Command.withHandler(
    Effect.fnUntraced(function* (flags) {
      const config = yield* resolveCliAuthConfig(flags, yield* GlobalFlag.LogLevel, {
        quietLogs: true,
      });
      const archived = yield* RunningServer.changeState({
        scopes: [AuthAccessReadScope],
        viaServer: () => userError("Stop T3 Code first, then retry."),
        locally: Effect.promise(() => import("./peerOffline.ts")).pipe(
          Effect.flatMap(({ quarantineOffline }) => quarantineOffline),
        ),
      }).pipe(
        Effect.scoped,
        Effect.provide(
          EnvironmentAuth.layerRuntime.pipe(
            Layer.provideMerge(ServerConfig.layer(config)),
            Layer.provide(Layer.succeed(References.MinimumLogLevel, "Error")),
          ),
        ),
      );
      yield* flags.json
        ? printJson({ archived })
        : Console.log(
            archived === 0
              ? "Nothing to archive."
              : `✓ Archived ${archived} ${archived === 1 ? "thread" : "threads"}.`,
          );
    }),
  ),
);

export const peerCommand = Command.make("peer").pipe(
  Command.withDescription("Share unsettled threads with other people's agents."),
  Command.withSubcommands([
    inviteCommand,
    joinCommand,
    listCommand,
    revokeCommand,
    quarantineCommand,
  ]),
);
