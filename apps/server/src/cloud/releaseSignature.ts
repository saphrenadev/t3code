import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

/** The `ssh-ed25519` keys that may sign a release's checksums. scripts/install.sh carries the same list. */
export const ReleaseSigningKeys = Context.Reference<ReadonlyArray<string>>(
  "t3/cloud/releaseSignature/ReleaseSigningKeys",
  {
    defaultValue: () => ["AAAAC3NzaC1lZDI1NTE5AAAAIHcPNeMgjI0c4733P3h+E8gTragSUHhQc0GpeEOIBkcX"],
  },
);
export const RELEASE_SIGNATURE_NAMESPACE = "t3-release";
export const RELEASE_SIGNATURE_FILE = "SHA256SUMS.sig";

export class ReleaseSignatureError extends Schema.TaggedError<ReleaseSignatureError>()(
  "ReleaseSignatureError",
  { reason: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {
  override get message(): string {
    return this.reason;
  }
}

const MAGIC = new TextEncoder().encode("SSHSIG");
const ARMOR = /^-----BEGIN SSH SIGNATURE-----\s([\sA-Za-z0-9+/=]+)-----END SSH SIGNATURE-----\s*$/;
const HASHES: Readonly<Record<string, string>> = { sha256: "SHA-256", sha512: "SHA-512" };

const uint32 = (value: number) => {
  const bytes = new Uint8Array(4);
  new DataView(bytes.buffer).setUint32(0, value);
  return bytes;
};

const concat = (parts: ReadonlyArray<Uint8Array>) => {
  const bytes = new Uint8Array(parts.reduce((length, part) => length + part.byteLength, 0));
  let offset = 0;
  for (const part of parts) {
    bytes.set(part, offset);
    offset += part.byteLength;
  }
  return bytes;
};

/** An SSH wire string: its length, then its bytes. */
export const sshString = (value: string | Uint8Array) => {
  const bytes = typeof value === "string" ? new TextEncoder().encode(value) : value;
  return concat([uint32(bytes.byteLength), bytes]);
};

/** Reads the strings that make up all of `bytes`; undefined when they do not. */
const sshStrings = (bytes: Uint8Array): ReadonlyArray<Uint8Array> | undefined => {
  const strings: Array<Uint8Array> = [];
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let offset = 0;
  while (offset < bytes.byteLength) {
    if (offset + 4 > bytes.byteLength) return undefined;
    const end = offset + 4 + view.getUint32(offset);
    if (end > bytes.byteLength) return undefined;
    strings.push(bytes.slice(offset + 4, end));
    offset = end;
  }
  return strings;
};

/** What `ssh-keygen -Y sign` signs in place of the message itself. */
export const signedReleaseMessage = async (message: Uint8Array<ArrayBuffer>, hash: string) =>
  concat([
    MAGIC,
    sshString(RELEASE_SIGNATURE_NAMESPACE),
    sshString(""),
    sshString(hash),
    sshString(new Uint8Array(await crypto.subtle.digest(HASHES[hash] ?? "", message))),
  ]);

const verify = async (
  message: Uint8Array<ArrayBuffer>,
  signature: string,
  keys: ReadonlyArray<string>,
): Promise<string | undefined> => {
  const armored = ARMOR.exec(signature)?.[1];
  if (armored === undefined) return "it is not an SSH signature";
  const blob = Uint8Array.from(atob(armored.replaceAll(/\s/g, "")), (char) => char.charCodeAt(0));
  const header = concat([MAGIC, uint32(1)]);
  if (!header.every((byte, index) => blob[index] === byte)) return "its format is unknown";
  const [publicKey, namespace, , hash, signed, ...rest] =
    sshStrings(blob.slice(header.byteLength)) ?? [];
  if (publicKey === undefined || namespace === undefined || hash === undefined) {
    return "it is incomplete";
  }
  if (signed === undefined || rest.length > 0) return "it is incomplete";
  const encodedKey = btoa(String.fromCharCode(...publicKey));
  if (!keys.includes(encodedKey)) return "the key that signed it is not trusted";
  const text = new TextDecoder();
  if (text.decode(namespace) !== RELEASE_SIGNATURE_NAMESPACE) return "it signs something else";
  const hashName = text.decode(hash);
  if (HASHES[hashName] === undefined) return "its hash is unknown";
  const [keyType, rawKey] = sshStrings(publicKey) ?? [];
  const [signatureType, rawSignature] = sshStrings(signed) ?? [];
  if (
    rawKey === undefined ||
    rawSignature === undefined ||
    text.decode(keyType) !== "ssh-ed25519" ||
    text.decode(signatureType) !== "ssh-ed25519"
  ) {
    return "it is not an Ed25519 signature";
  }
  const key = await crypto.subtle.importKey("raw", new Uint8Array(rawKey), "Ed25519", false, [
    "verify",
  ]);
  return (await crypto.subtle.verify(
    "Ed25519",
    key,
    new Uint8Array(rawSignature),
    await signedReleaseMessage(message, hashName),
  ))
    ? undefined
    : "it does not match";
};

/** Fails unless a trusted release key signed `message`, as `ssh-keygen -Y sign -n t3-release` does. */
export const verifyReleaseSignature = Effect.fn("cloud.release_signature.verify")(function* (
  message: Uint8Array,
  signature: string,
) {
  const keys = yield* ReleaseSigningKeys;
  const problem = yield* Effect.tryPromise({
    try: () => verify(new Uint8Array(message), signature, keys),
    catch: (cause) =>
      new ReleaseSignatureError({ reason: "The release signature could not be read.", cause }),
  });
  if (problem !== undefined) {
    return yield* new ReleaseSignatureError({
      reason: `The release signature was refused: ${problem}.`,
    });
  }
});
