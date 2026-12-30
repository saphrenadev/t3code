import { cliArchiveFileName } from "@t3tools/shared/cliRelease";
import * as Layer from "effect/Layer";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

import {
  ReleaseSigningKeys,
  RELEASE_SIGNATURE_FILE,
  RELEASE_SIGNATURE_NAMESPACE,
  signedReleaseMessage,
  sshString,
} from "../src/cloud/releaseSignature.ts";

const encoder = new TextEncoder();
const base64 = (bytes: Uint8Array) => btoa(String.fromCharCode(...bytes));
const join = (...parts: ReadonlyArray<Uint8Array>) =>
  Uint8Array.from(parts.flatMap((part) => [...part]));

/** A throwaway release key and what `ssh-keygen -Y sign -n t3-release` writes with it. */
export const createReleaseSigner = async () => {
  const pair = await crypto.subtle.generateKey("Ed25519", true, ["sign", "verify"]);
  if (!("privateKey" in pair)) throw new Error("Expected an Ed25519 key pair.");
  const raw = new Uint8Array(await crypto.subtle.exportKey("raw", pair.publicKey));
  const publicKey = join(sshString("ssh-ed25519"), sshString(raw));
  const sign = async (message: string) => {
    const signature = await crypto.subtle.sign(
      "Ed25519",
      pair.privateKey,
      await signedReleaseMessage(encoder.encode(message), "sha512"),
    );
    const blob = join(
      encoder.encode("SSHSIG"),
      Uint8Array.of(0, 0, 0, 1),
      sshString(publicKey),
      sshString(RELEASE_SIGNATURE_NAMESPACE),
      sshString(""),
      sshString("sha512"),
      sshString(join(sshString("ssh-ed25519"), sshString(new Uint8Array(signature)))),
    );
    return `-----BEGIN SSH SIGNATURE-----\n${base64(blob)}\n-----END SSH SIGNATURE-----\n`;
  };
  return { key: base64(publicKey), sign };
};
export const makeReleaseSigner = Effect.promise(createReleaseSigner);

/** Serves the signature of `checksums` beside whatever else `httpClient` serves. */
export const withReleaseSignature = (
  httpClient: HttpClient.HttpClient,
  checksums: string,
  signer: Effect.Success<typeof makeReleaseSigner>,
) =>
  HttpClient.make((request) =>
    new URL(request.url).pathname.endsWith(`/${RELEASE_SIGNATURE_FILE}`)
      ? Effect.promise(() => signer.sign(checksums)).pipe(
          Effect.map((signature) => HttpClientResponse.fromWeb(request, new Response(signature))),
        )
      : httpClient.execute(request),
  );

/** A verified cache hit still gets fresh, signed checksums. Any archive download is a test failure. */
const cachedSigner = createReleaseSigner();
export const cachedReleaseKeys = Layer.effect(
  ReleaseSigningKeys,
  Effect.promise(async () => [(await cachedSigner).key]),
);
export const cachedRelease = (version: string) => {
  const sums = (["linux-x64", "linux-arm64", "darwin-arm64", "win32-x64", "win32-arm64"] as const)
    .map((key) => `${"0".repeat(64)}  ${cliArchiveFileName(version, key)}\n`)
    .join("");
  return HttpClient.make((request) =>
    Effect.gen(function* () {
      const asset = new URL(request.url).pathname;
      if (asset.endsWith(`/v${version}/SHA256SUMS`))
        return HttpClientResponse.fromWeb(request, new Response(sums));
      if (asset.endsWith(`/v${version}/SHA256SUMS.sig`)) {
        const signature = yield* Effect.promise(async () => (await cachedSigner).sign(sums));
        return HttpClientResponse.fromWeb(request, new Response(signature));
      }
      return yield* Effect.die(`Unexpected archive download: ${asset}`);
    }),
  );
};
