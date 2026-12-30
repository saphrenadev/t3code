import type { ServerSettings } from "@t3tools/contracts/settings";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import * as ServerConfig from "../config.ts";
import { peerHistory, type StoredPeerHistory } from "./peerHistory.ts";

/** Extra folders to keep from peers, separated as in PATH: backups or agents kept elsewhere. */
const PRIVATE_PATHS_ENV = "T3CODE_PEER_PRIVATE_PATHS";

/**
 * Agents keep their history in hidden folders of the home folder, so all of those are private
 * except what builds and shells read. A new agent is then covered without being named here.
 */
const HOME_READABLE = new Set([
  ".asdf",
  ".bash_aliases",
  ".bash_profile",
  ".bashrc",
  ".bun",
  ".cargo",
  ".deno",
  ".elan",
  ".gitconfig",
  ".mise",
  ".npm",
  ".nvm",
  ".pnpm-store",
  ".profile",
  ".pyenv",
  ".rbenv",
  ".rustup",
  ".volta",
  ".yarnrc",
  ".yarnrc.yml",
  ".zprofile",
  ".zshenv",
  ".zshrc",
]);
/** Hidden folders that hold both kinds. Everything in them is private except these. */
const MIXED_FOLDERS: Record<string, ReadonlySet<string>> = {
  ".config": new Set(["git"]),
  ".local": new Set(["bin", "lib", "share"]),
  ".local/share": new Set(["fnm", "mise", "pnpm", "uv", "vite-plus"]),
  // Codex starts its sandbox from its own packages.
  ".codex": new Set([".tmp", "packages", "tmp"]),
  ".cargo": new Set(["bin", "config.toml", "env", "git", "registry"]),
};
const CODEX_READABLE = MIXED_FOLDERS[".codex"]!;
/** The working copies under T3 Code's own folder. */
const T3_READABLE = new Set(["projects", "scratch", "source", "tools", "worktrees"]);

/**
 * What an agent holding a peer's text may not read: T3 Code's data, the history and logins of
 * every agent on this machine, and other secrets in the home folder. `roots` are the folders the
 * thread works in. One inside a private folder stays readable; what lies beside it does not.
 */
export const peerPrivatePaths = Effect.fn("peerPrivatePaths")(function* (
  providerInstances: ServerSettings["providerInstances"],
  roots: ReadonlyArray<string>,
  stored?: StoredPeerHistory,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const config = yield* ServerConfig.ServerConfig;
  const home = yield* HostProcess.HomeDirectory;
  const environment = yield* HostProcess.Environment;
  const separator = (yield* HostProcess.isWindows) ? ";" : ":";

  const list = (directory: string) =>
    fs.readDirectory(directory).pipe(Effect.orElseSucceed((): ReadonlyArray<string> => []));
  const except = Effect.fnUntraced(function* (directory: string, readable: ReadonlySet<string>) {
    const names = yield* list(directory);
    return names.filter((name) => !readable.has(name)).map((name) => path.join(directory, name));
  });
  const contains = (directory: string, candidate: string) => {
    const relative = path.relative(directory, candidate);
    return relative !== "" && relative !== ".." && !relative.startsWith(`..${path.sep}`)
      ? !path.isAbsolute(relative)
      : false;
  };
  const holdsRoot = (entry: string) =>
    roots.some((root) => entry === root || contains(entry, root));
  const aroundRoots = (entry: string): Effect.Effect<ReadonlyArray<string>> =>
    roots.includes(entry)
      ? Effect.succeed([])
      : holdsRoot(entry)
        ? Effect.flatMap(list(entry), (names) =>
            Effect.forEach(
              names.map((name) => path.join(entry, name)),
              aroundRoots,
            ),
          ).pipe(Effect.map((entries) => entries.flat()))
        : Effect.succeed([entry]);

  const history = yield* peerHistory(providerInstances, roots, stored);
  const custom = (environment[PRIVATE_PATHS_ENV] ?? "").split(separator);
  const absolute = (paths: ReadonlyArray<string>) =>
    paths
      .map((value) => expandHomePath(value.trim(), home))
      // A variable set to the home folder itself would hide every project in it.
      .filter((value) => path.isAbsolute(value) && !contains(value, home) && value !== home);

  const homeEntries = (yield* list(home)).filter(
    (name) =>
      name.startsWith(".") && !HOME_READABLE.has(name) && !Object.hasOwn(MIXED_FOLDERS, name),
  );
  const entries = yield* Effect.all(
    [
      Effect.succeed(homeEntries.map((name) => path.join(home, name))),
      ...Object.entries(MIXED_FOLDERS).map(([folder, readable]) =>
        except(path.join(home, folder), readable),
      ),
      ...history.codexHomes.map((folder) => except(folder, CODEX_READABLE)),
      except(config.baseDir, T3_READABLE),
      Effect.succeed([
        path.join(home, "Library", "Application Support"),
        path.join(home, "Library", "Keychains"),
        config.stateDir,
        ...history.folders,
      ]),
    ],
    { concurrency: "unbounded" },
  );
  // T3 Code's folder can be a hidden one, whose own entries were just judged one by one.
  const candidates = entries.flat().filter((entry) => entry !== config.baseDir);
  // A workspace nested inside a hidden home folder can be reopened. An actual
  // transcript, session directory or T3 database never becomes a workspace exception.
  const denied = [
    ...new Set([
      ...(yield* Effect.forEach([...new Set(candidates)], aroundRoots)).flat(),
      ...history.privatePaths,
      ...absolute(custom),
      path.join(config.baseDir, "runtime", "db-backup"),
      path.join(config.baseDir, "backups"),
      config.stateDir,
    ]),
  ];
  const real = yield* Effect.forEach(
    denied,
    (entry) => fs.realPath(entry).pipe(Effect.orElseSucceed(() => entry)),
    { concurrency: 16 },
  );
  return [...new Set([...denied, ...real])].toSorted();
});
