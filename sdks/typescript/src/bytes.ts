// Bytes the host hands out, as the app's own `Uint8Array`. Pure: no host
// imports and nothing run at load time.

/** `v` as an array of this realm. StarlingMonkey makes the host's lists of
 * bytes in a realm of its own, where `v instanceof Uint8Array` is false here:
 * a view over the same bytes then, so that an app does not notice its engine.
 * Bytes of the host go through this before the app sees them. */
export function own(v: Uint8Array): Uint8Array {
  const { buffer, byteOffset, byteLength } = v;
  return v instanceof Uint8Array ? v : new Uint8Array(buffer, byteOffset, byteLength);
}
