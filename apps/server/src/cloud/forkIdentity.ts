import { CLI_RELEASE_REPOSITORY } from "@t3tools/shared/cliRelease";

/** Beside `.install-complete` in every runtime of this fork. A stock build of the same version has
    none, so neither a cached stock runtime nor a stock launcher passes for ours. */
export const FORK_IDENTITY_FILE = ".fork-identity";

export interface ForkIdentity {
  readonly version: string;
  readonly repository: string;
  /** The verified release archive this runtime was unpacked from. */
  readonly archiveSha256: string;
  /** Whether this build can hold another person's message apart; stock builds cannot. */
  readonly peerSupport: boolean;
}

export const encodeForkIdentity = (version: string, archiveSha256: string): string =>
  `${JSON.stringify({
    version,
    repository: CLI_RELEASE_REPOSITORY,
    archiveSha256,
    peerSupport: true,
  } satisfies ForkIdentity)}\n`;

/** The identity in `contents`; undefined for another version, another repository, or anything else. */
export function parseForkIdentity(contents: string, version: string): ForkIdentity | undefined {
  let value: unknown;
  try {
    value = JSON.parse(contents);
  } catch {
    return undefined;
  }
  if (typeof value !== "object" || value === null) return undefined;
  const { archiveSha256, peerSupport, ...rest } = value as Partial<ForkIdentity>;
  return rest.version === version &&
    rest.repository === CLI_RELEASE_REPOSITORY &&
    typeof archiveSha256 === "string" &&
    /^[0-9a-f]{64}$/.test(archiveSha256)
    ? { version, repository: rest.repository, archiveSha256, peerSupport: peerSupport === true }
    : undefined;
}
