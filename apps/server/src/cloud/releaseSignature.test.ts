// oxlint-disable effecttsgo/node-builtin-import -- Reads the shell installer beside this package.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { makeReleaseSigner } from "../../testkit/releaseSigning.ts";
import { ReleaseSigningKeys, verifyReleaseSignature } from "./releaseSignature.ts";

const checksums = "abc  t3-1.2.3-linux-x64.tar.gz\n";
// Written by `ssh-keygen -Y sign -n t3-release` with the release key.
const signature = `-----BEGIN SSH SIGNATURE-----
U1NIU0lHAAAAAQAAADMAAAALc3NoLWVkMjU1MTkAAAAgdw814yCMjRzjvfc/eH4TyBOtqB
JQeFBzQal4Q4gGRxcAAAAKdDMtcmVsZWFzZQAAAAAAAAAGc2hhNTEyAAAAUwAAAAtzc2gt
ZWQyNTUxOQAAAEAa4mwfU0H8VsrEgRSvmEvbtVfhT8o7Y18JwIr1nIVfSI5+dmRCL/YjY8
DRXtXrrGLijfmXXFm2aAlmJlc72bYG
-----END SSH SIGNATURE-----
`;
const bytes = (text: string) => new TextEncoder().encode(text);

it.effect("accepts what ssh-keygen signed with the release key, and nothing else", () =>
  Effect.gen(function* () {
    yield* verifyReleaseSignature(bytes(checksums), signature);

    const refusal = (message: string, signed: string) =>
      verifyReleaseSignature(bytes(message), signed).pipe(
        Effect.flip,
        Effect.map((error) => error.reason),
      );
    assert.include(yield* refusal(checksums.replace("abc", "abd"), signature), "does not match");
    assert.include(yield* refusal(checksums, "not a signature"), "not an SSH signature");
    const truncated = signature.replace(/\n[^\n]+\n-----END/, "\n-----END");
    assert.include(yield* refusal(checksums, truncated), "refused");

    const stranger = yield* makeReleaseSigner;
    const forged = yield* Effect.promise(() => stranger.sign(checksums));
    assert.include(yield* refusal(checksums, forged), "not trusted");
    yield* verifyReleaseSignature(bytes(checksums), forged).pipe(
      Effect.provideService(ReleaseSigningKeys, [stranger.key]),
    );
  }),
);

it.effect("trusts the same keys as the shell installer", () =>
  Effect.gen(function* () {
    const installer = NodeFS.readFileSync(
      NodePath.resolve(import.meta.dirname, "../../../../scripts/install.sh"),
      "utf8",
    );
    const signers = /^release_signers="([^"]+)"$/m.exec(installer)?.[1]?.split("\n");
    assert.deepEqual(
      signers,
      (yield* ReleaseSigningKeys).map((key) => `t3-release ssh-ed25519 ${key}`),
    );
  }),
);
