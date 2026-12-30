import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";

import { ProviderInstanceRegistry } from "../provider/ProviderInstanceRegistry.ts";
import { readStoredPeerHistory } from "./peerHistory.ts";

import * as ServerConfig from "../config.ts";
import { readPeerState } from "../mcp/peerToolIsolation.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import { RuntimePolicyResolveError, RuntimePolicyV2 } from "../orchestration-v2/RuntimePolicy.ts";
import * as ServerSettings from "../serverSettings.ts";
import { ISOLATED_DRIVERS } from "./peerAdmission.ts";
import { currentGrant } from "./peerGrants.ts";
import * as PeerMessageStore from "./PeerMessageStore.ts";
import { peerPrivatePaths } from "./peerPrivatePaths.ts";
import { activeTaint } from "./peerTaint.ts";

/**
 * Lays isolation over another runtime policy while a thread's session holds a peer's text. Without
 * the user's leave for that peer the turn asks before every action, whatever mode the thread is in.
 */
export const layerIsolatingPeers: Layer.Layer<
  RuntimePolicyV2,
  never,
  | RuntimePolicyV2
  | SqlClient.SqlClient
  | ProviderInstanceRegistry
  | FileSystem.FileSystem
  | Path.Path
  | ProviderAdapterRegistry.ProviderAdapterRegistryV2
  | ServerConfig.ServerConfig
  | ServerSettings.ServerSettingsService
> = Layer.effect(
  RuntimePolicyV2,
  Effect.gen(function* () {
    const base = yield* RuntimePolicyV2;
    const sql = yield* SqlClient.SqlClient;
    const instances = yield* ProviderInstanceRegistry;
    const store = yield* PeerMessageStore.PeerMessageStore;
    const adapters = yield* ProviderAdapterRegistry.ProviderAdapterRegistryV2;
    const serverSettings = yield* ServerSettings.ServerSettingsService;
    const services = yield* Effect.context<
      FileSystem.FileSystem | Path.Path | ServerConfig.ServerConfig
    >();

    return RuntimePolicyV2.of({
      resolve: Effect.fn("RuntimePolicyV2.resolveIsolatingPeers")(function* (input) {
        const policy = yield* base.resolve(input);
        const state = yield* readPeerState(store);
        if (state === "off") return policy;
        const taint = state === "unreadable" ? undefined : activeTaint(state, input.thread.id);
        if (taint === null) return policy;

        const refuse = (cause: unknown) =>
          new RuntimePolicyResolveError({
            projectId: input.thread.projectId,
            providerInstanceId: input.modelSelection.instanceId,
            cause,
          });
        const adapter = yield* adapters
          .get(input.modelSelection.instanceId)
          .pipe(Effect.mapError(refuse));
        if (!ISOLATED_DRIVERS.has(adapter.driver)) {
          return yield* refuse(
            "This thread holds another person's message, which only Claude and Codex can be kept from acting on alone.",
          );
        }
        const fullAccess =
          state !== "unreadable" &&
          taint !== undefined &&
          taint.fromRead !== true &&
          taint.withdrawn !== true &&
          currentGrant(state.inbound, taint, yield* DateTime.now)?.allowFullAccess === true;
        if (fullAccess) {
          return ProviderAdapter.ProviderAdapterRuntimePolicy.make({
            ...policy,
            peerIsolation: { deniedPaths: [], fullAccess },
          });
        }
        const {
          environment: _login,
          approvalPolicy: _approval,
          sandboxPolicy: _sandbox,
          ...rest
        } = policy;
        const settings = yield* serverSettings.getSettings.pipe(Effect.mapError(refuse));
        const history = yield* readStoredPeerHistory(sql, yield* instances.listInstances).pipe(
          Effect.mapError(refuse),
        );
        const deniedPaths = yield* peerPrivatePaths(
          settings.providerInstances,
          [...(policy.cwd === null ? [] : [policy.cwd]), ...(policy.workspace?.extraRoots ?? [])],
          history,
        ).pipe(Effect.provide(services), Effect.mapError(refuse));
        return ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          ...rest,
          runtimeMode: "approval-required",
          peerIsolation: { deniedPaths, fullAccess },
        });
      }),
    });
  }),
);
