// oxlint-disable effecttsgo/node-builtin-import -- Shared with the standalone launcher, which has no Effect runtime.
import * as NodeFSP from "node:fs/promises";
import * as NodeModule from "node:module";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { FORK_IDENTITY_FILE, parseForkIdentity } from "./forkIdentity.ts";
import { isExactServiceVersion, parseServiceState, SERVICE_STATE_FILE } from "./serviceProtocol.ts";
import { acquireServiceSelectionLock } from "./serviceSelectionLock.ts";

/** Beside service-state.json, whose format a stock launcher also reads and which cannot describe an
    update to the same version. */
const SERVICE_HOTFIX_FILE = "service-hotfix-state.json";
export const HOTFIX_RUNTIME_PREFIX = ".hotfix-swap-";

/** A rebuild of an installed version, waiting in `directory` beside it. */
export interface HotfixRuntime {
  readonly version: string;
  /** Archive digests, as in the runtimes' identity files. */
  readonly from: string;
  readonly to: string;
  readonly directory: string;
}

/** `staged` and `swapped` are unfinished: the next launcher start continues from them. */
export type HotfixPhase = "staged" | "swapped" | "committed" | "rolled-back";

export interface HotfixState extends HotfixRuntime {
  readonly phase: HotfixPhase;
  readonly reason?: string;
}

const PHASES: ReadonlySet<string> = new Set(["staged", "swapped", "committed", "rolled-back"]);

export const hotfixRuntimeName = (version: string, archiveSha256: string) =>
  `${HOTFIX_RUNTIME_PREFIX}${version}-${archiveSha256.slice(0, 12)}`;

const versionsDir = (baseDir: string) => NodePath.join(baseDir, "runtime", "versions");

export const hotfixStatePath = (baseDir: string) =>
  NodePath.join(baseDir, "runtime", SERVICE_HOTFIX_FILE);

export const hotfixIsUnfinished = (
  state: HotfixState | undefined,
): state is HotfixState & { readonly phase: "staged" | "swapped" } =>
  state?.phase === "staged" || state?.phase === "swapped";

function parseHotfixState(contents: string): HotfixState | undefined {
  let value: Partial<HotfixState> | null;
  try {
    value = JSON.parse(contents) as Partial<HotfixState> | null;
  } catch {
    return undefined;
  }
  const { version, from, to, phase, reason } = value ?? {};
  if (
    typeof version !== "string" ||
    !isExactServiceVersion(version) ||
    typeof from !== "string" ||
    !/^[a-f0-9]{64}$/.test(from) ||
    typeof to !== "string" ||
    !/^[a-f0-9]{64}$/.test(to) ||
    from === to ||
    typeof phase !== "string" ||
    !PHASES.has(phase)
  ) {
    return undefined;
  }
  // Derived rather than read, so an edited file cannot name a directory to swap in or delete.
  const directory = hotfixRuntimeName(version, to);
  if (value?.directory !== directory) return undefined;
  return {
    version,
    from,
    to,
    directory,
    phase,
    ...(typeof reason === "string" ? { reason } : {}),
  };
}

export async function readHotfixState(baseDir: string): Promise<HotfixState | undefined> {
  const marker = await NodeFSP.readFile(hotfixStatePath(baseDir), "utf8").catch(missing);
  if (marker === undefined) return undefined;
  const hotfix = parseHotfixState(marker);
  if (hotfix === undefined) throw new Error("Unreadable service rebuild state.");
  return hotfix;
}

export const encodeHotfixState = (state: HotfixState): string =>
  `${JSON.stringify(state, null, 2)}\n`;

const AT_FDCWD = -100;
const EXCHANGE = 2;

/**
 * Swaps two directories in one step, so a crash never leaves either name empty. Throws without
 * changing anything where the system cannot. `packagesFrom` is a runtime directory that holds
 * koffi: the launcher runs from a lone executable without packages beside it.
 */
export function exchangeDirectories(left: string, right: string, packagesFrom: string): void {
  const load = NodeModule.createRequire(NodePath.join(packagesFrom, "package.json"));
  // Development bundles have their native dependency next to the server instead of the archive.
  let koffi: typeof import("koffi");
  try {
    koffi = load("koffi") as typeof import("koffi");
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "MODULE_NOT_FOUND") throw error;
    koffi = NodeModule.createRequire(import.meta.url)("koffi") as typeof import("koffi");
  }
  // oxlint-disable-next-line t3code/no-global-process-runtime -- Standalone launcher has no Effect runtime.
  const platform = NodeOS.platform();
  let result: number;
  if (platform === "linux") {
    const renameat2 = koffi
      .load("libc.so.6")
      .func("int renameat2(int, const char *, int, const char *, unsigned int)");
    result = renameat2(AT_FDCWD, left, AT_FDCWD, right, EXCHANGE) as number;
  } else if (platform === "darwin") {
    const renamex = koffi
      .load("/usr/lib/libSystem.B.dylib")
      .func("int renamex_np(const char *, const char *, unsigned int)");
    result = renamex(left, right, EXCHANGE) as number;
  } else {
    throw new Error(`Cannot swap directories in one step on ${platform}.`);
  }
  if (result !== 0) {
    throw new Error(`Could not swap ${left} and ${right} (errno ${koffi.errno()}).`);
  }
}

const installedArchive = async (directory: string, version: string) => {
  const [sentinel, identity] = await Promise.all(
    [".install-complete", FORK_IDENTITY_FILE].map((name) =>
      NodeFSP.readFile(NodePath.join(directory, name), "utf8").catch(() => ""),
    ),
  );
  const parsed = parseForkIdentity(identity ?? "", version);
  return sentinel?.trim() === version && parsed?.peerSupport === true
    ? parsed.archiveSha256
    : undefined;
};

/** Which builds are at the live and the waiting place now; what the state says can trail them. */
export async function hotfixPlacement(baseDir: string, hotfix: HotfixRuntime) {
  const live = NodePath.join(versionsDir(baseDir), hotfix.version);
  const waiting = NodePath.join(versionsDir(baseDir), hotfix.directory);
  const [liveArchive, waitingArchive] = await Promise.all([
    installedArchive(live, hotfix.version),
    installedArchive(waiting, hotfix.version),
  ]);
  return {
    live,
    waiting,
    /** The fixed build waits and the installed one is the build it fixes. */
    ready: liveArchive === hotfix.from && waitingArchive === hotfix.to,
    /** The fixed build is live. */
    applied: liveArchive === hotfix.to,
    /** The fixed build is live and the build it replaced can come back. */
    reversible: liveArchive === hotfix.to && waitingArchive === hotfix.from,
  };
}

/** All service selections, including same-version swaps, serialize on the same lease. */
export const selectionPath = (baseDir: string) =>
  NodePath.join(baseDir, "runtime", SERVICE_STATE_FILE);

const missing = (cause: unknown) => {
  if ((cause as NodeJS.ErrnoException).code === "ENOENT") return undefined;
  throw cause;
};

/** Call under the selection lease. Never replace an unfinished trial or its rollback partner. */
export async function assertSelectionIdle(baseDir: string) {
  const state = await NodeFSP.readFile(selectionPath(baseDir), "utf8").catch(missing);
  const selected = state === undefined ? undefined : parseServiceState(state);
  if (state !== undefined && selected === undefined)
    throw new Error("Unreadable service selection.");
  const hotfix = await readHotfixState(baseDir);
  if (selected?.update?.status === "pending" || hotfixIsUnfinished(hotfix)) {
    throw new Error("The background service is already trying an update. Wait for it to finish.");
  }
  return selected;
}

/**
 * Publishes an unpacked, verified runtime without ever removing a working binary first.
 * A launcher may be running the official build out of this folder. A different fork build
 * in active use needs a service trial, including when the installer is run a second time.
 */
export async function publishVerifiedRuntime(staged: string, target: string, bootstrap = false) {
  const version = NodePath.basename(target);
  const parent = NodePath.dirname(target);
  const baseDir = NodePath.dirname(NodePath.dirname(parent));
  if (
    !isExactServiceVersion(version) ||
    parent !== versionsDir(baseDir) ||
    NodePath.dirname(staged) !== parent ||
    !NodePath.basename(staged).startsWith(".staging-") ||
    !(await NodeFSP.lstat(staged)).isDirectory()
  )
    throw new Error("Expected a staged runtime beside its version directory.");
  const release = await acquireServiceSelectionLock(selectionPath(baseDir));
  try {
    const selected = await assertSelectionIdle(baseDir);
    const expected = await installedArchive(staged, version);
    if (expected === undefined) throw new Error("The staged runtime has no verified identity.");
    const existing = await NodeFSP.lstat(target).catch(missing);
    if (existing === undefined) {
      await NodeFSP.rename(staged, target);
      return true;
    }
    if (!existing.isDirectory()) throw new Error("The runtime path is not a real directory.");
    // oxlint-disable-next-line t3code/no-global-process-runtime -- The installer runs outside Effect.
    const binary = NodeOS.platform() === "win32" ? "t3.exe" : "t3";
    const entry = await NodeFSP.lstat(NodePath.join(target, binary)).catch(missing);
    const current = entry?.isFile() ? await installedArchive(target, version) : undefined;
    if (current === expected) return false;
    if (current !== undefined && (bootstrap || selected?.activeVersion === version)) {
      throw new Error("This version has a newer build. Run 't3 update' to try it with rollback.");
    }
    exchangeDirectories(staged, target, staged);
    return true;
  } finally {
    release();
  }
}
