import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeWS from "@effect/platform-node/NodeWS";
import { AuthEnvironmentMaintainScope } from "@t3tools/contracts/auth";
import {
  ORCHESTRATION_PROTOCOL_QUERY_PARAM,
  ORCHESTRATION_PROTOCOL_VERSION,
} from "@t3tools/contracts/environment";
import { WS_METHODS, WsRpcGroup } from "@t3tools/contracts/rpc";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as RpcClient from "effect/rpc/RpcClient";
import * as RpcSerialization from "effect/rpc/RpcSerialization";
import * as Socket from "effect/socket/Socket";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerConfig from "../config.ts";

/** The running server already has a channel to its launcher. Use the same authenticated
 * maintenance RPC as the desktop client, with a one-command CLI session. */
export const requestHotfix = Effect.fn("cli.update.request_hotfix")(function* (
  config: ServerConfig.ServerConfig["Service"],
  origin: string,
  targetVersion: string,
) {
  const url = new URL("/ws", origin);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  url.searchParams.set(ORCHESTRATION_PROTOCOL_QUERY_PARAM, String(ORCHESTRATION_PROTOCOL_VERSION));
  return yield* Effect.gen(function* () {
    const auth = yield* EnvironmentAuth.EnvironmentAuth;
    return yield* Effect.acquireUseRelease(
      auth.issueSession({
        scopes: [AuthEnvironmentMaintainScope],
        subject: "cli",
        label: "t3 update",
        ttl: Duration.minutes(2),
      }),
      (session) => {
        const protocol = RpcClient.layerProtocolSocket().pipe(
          Layer.provide(
            Socket.layerWebSocket(url.toString(), {
              headers: { authorization: `Bearer ${session.token}` },
            }).pipe(Layer.provide(NodeWS.layerWebSocketConstructor)),
          ),
          Layer.provide(RpcSerialization.layerJson),
        );
        return Effect.gen(function* () {
          const client = yield* RpcClient.make(WsRpcGroup);
          return yield* client[WS_METHODS.serverUpdateServer]({ targetVersion });
        }).pipe(Effect.scoped, Effect.provide(protocol), Effect.timeout("90 seconds"));
      },
      (session) => auth.revokeSession(session.sessionId).pipe(Effect.ignore({ log: true })),
    );
  }).pipe(
    Effect.provide(
      EnvironmentAuth.layerRuntime.pipe(
        Layer.provide(Layer.merge(ServerConfig.layer(config), NodeCrypto.layer)),
      ),
    ),
  );
});
