// URL splitting for `http.fetch`, and its error. Pure: no host imports,
// so the unit tests run it under node.

export type FetchKind = "not-allowed" | "unavailable" | "timeout" | "invalid-request" | "unknown-outcome" | "too-large";

/** Why a request failed (no response): DNS, refused, timeout, denied by
 * the host's egress rules, ... */
export class FetchError extends Error {
  constructor(message: string, readonly kind: FetchKind = "invalid-request", readonly sent: "no" | "maybe" = "no") {
    super(message);
    this.name = "FetchError";
  }
}

/** `url` split into scheme, authority and path (with query). */
export function splitUrl(url: string): { scheme: "HTTP" | "HTTPS"; authority: string; path: string } {
  const m = /^([a-zA-Z][a-zA-Z0-9+.-]*):\/\/([^/?#]*)([^#]*)/.exec(url);
  if (!m) throw new FetchError(`${url}: not an absolute URL`);
  const scheme = m[1].toLowerCase();
  if (scheme !== "http" && scheme !== "https") throw new FetchError(`${url}: unsupported scheme ${m[1]}`);
  if (m[2] === "") throw new FetchError(`${url}: no host`);
  const rest = m[3] === "" ? "/" : m[3].startsWith("/") ? m[3] : `/${m[3]}`;
  return { scheme: scheme === "https" ? "HTTPS" : "HTTP", authority: m[2], path: rest };
}


/** Only for the response future. A body failure is always uncertain. */
export function outcome(code: string): [FetchKind, "no" | "maybe"] {
  switch (code) {
    case "DNS-timeout":
    case "connection-timeout":
      return ["timeout", "no"];
    case "DNS-error":
    case "destination-not-found":
    case "destination-unavailable":
    case "destination-IP-unroutable":
    case "connection-refused":
    case "connection-terminated":
    case "connection-limit-reached":
    case "TLS-protocol-error":
    case "TLS-certificate-error":
    case "TLS-alert-received":
      return ["unavailable", "no"];
    case "destination-IP-prohibited":
    case "HTTP-request-denied":
      return ["not-allowed", "no"];
    case "connection-read-timeout":
    case "connection-write-timeout":
    case "HTTP-response-timeout":
      return ["timeout", "maybe"];
    case "HTTP-request-length-required":
    case "HTTP-request-method-invalid":
    case "HTTP-request-URI-invalid":
    case "HTTP-request-URI-too-long":
      return ["invalid-request", "no"];
    case "HTTP-request-body-size":
    case "HTTP-request-header-section-size":
    case "HTTP-request-header-size":
    case "HTTP-request-trailer-section-size":
    case "HTTP-request-trailer-size":
    case "HTTP-response-header-section-size":
    case "HTTP-response-header-size":
    case "HTTP-response-body-size":
    case "HTTP-response-trailer-section-size":
    case "HTTP-response-trailer-size":
      return ["too-large", "maybe"];
    default:
      return ["unknown-outcome", "maybe"];
  }
}
