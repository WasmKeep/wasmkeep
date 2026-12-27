"""Regenerate the webhook cases with Python's standard library."""
import base64
import hashlib
import hmac
from pathlib import Path

DEST = Path(__file__).resolve().parents[1] / "crates/wasmkeep-sdk/src/webhook/verify-vectors.txt"
BODY = b'{ "id": "e1" }\n\x00\xff'
KEY = "test-only"
NOW = 1700000000
ID = "msg_1"


def tag(prefix="", key=KEY):
    return hmac.digest(key.encode(), prefix.encode() + BODY, hashlib.sha256)


def b64(data):
    return base64.b64encode(data).decode()


def vectors():
    rows = ["# case|format|body-hex|headers (name:value;...)|secrets (;...)|now|tolerance|result|id|time"]

    def case(name, form, headers, result="ok", keys=KEY, body=BODY, now=NOW, tolerance=""):
        ident = ID if result == "ok" and form == "standard" else ""
        stamp = str(NOW) if result == "ok" and form != "hex" else ""
        rows.append("|".join([name, form, body.hex(), headers, keys, str(now), str(tolerance), result, ident, stamp]))

    sig = "X-Sig:sha256=" + tag().hex()
    case("raw", "hex", sig)
    case("changed", "hex", sig, "no-match", body=BODY[:-1])
    case("absent", "hex", "", "no-signature")
    case("duplicate", "hex", sig + ";" + sig.lower(), "malformed")
    case("prefix", "hex", sig.replace("sha256", "sha1"), "malformed")
    case("hex-digit", "hex", sig[:-1] + "g", "malformed")
    case("short", "hex", sig[:-2], "malformed")
    case("empty", "hex", "X-Sig:sha256=" + tag(key="").hex(), "bad-secret", "")
    case("empty-rotated", "hex", sig, "bad-secret", KEY + ";")
    case("eight", "hex", sig, keys="old;" * 7 + KEY)
    case("nine", "hex", sig, "bad-secret", "old;" * 8 + KEY)

    timed = tag(f"{NOW}.").hex()
    other = tag().hex()
    start = f"x-sig:t={NOW},"
    header = start + "v1=" + timed
    case("timed", "timestamped", header)
    case("zero", "timestamped", header, tolerance=0)
    case("changed-time", "timestamped", header.replace(str(NOW), str(NOW + 1)), "no-match")
    case("invalid-time", "timestamped", header.replace(str(NOW), "+" + str(NOW)), "malformed")
    case("overflow", "timestamped", header.replace(str(NOW), str(2**64)), "malformed")
    case("double-time", "timestamped", header + f",t={NOW}", "malformed")
    case("stale", "timestamped", header, "too-old", now=NOW + 301)
    case("edge", "timestamped", header, now=NOW - 300)
    case("future", "timestamped", header, "too-far-in-the-future", now=NOW - 301)
    case("scheme", "timestamped", start + "v0=" + timed, "no-signature")
    case("several", "timestamped", start + f"v0=x,v1={other},v1={timed}", keys="old;" + KEY)
    case("sixteen", "timestamped", header + (",v1=" + other) * 15)
    case("seventeen", "timestamped", header + (",v1=" + other) * 16, "malformed")
    case("bad-last", "timestamped", header + ",v1=0", "malformed")

    key = b64(KEY.encode())
    secret = "whsec_" + key
    start = f"webhook-id:{ID};webhook-timestamp:{NOW};webhook-signature:"
    signed = "v1," + b64(tag(f"{ID}.{NOW}."))
    case("standard", "standard", start + signed, keys=secret)
    case("bare", "standard", start + signed, keys=key)
    case("rotate", "standard", start + "v1a,x v1," + b64(tag()) + " " + signed, keys="b2xk;" + secret)
    case("id", "standard", (start + signed).replace(ID, "msg_2"), "no-match", secret)
    case("duplicate-id", "standard", start + signed + ";Webhook-ID:other", "malformed", secret)
    case("duplicate-time", "standard", start + signed + ";webhook-timestamp:0", "malformed", secret)
    case("duplicate-sig", "standard", start + signed + ";Webhook-Signature:" + signed, "malformed", secret)
    case("missing-id", "standard", start.split(";", 1)[1] + signed, "malformed", secret)
    case("too-many", "standard", start + signed + " v1a,x" * 16, "malformed", secret)
    case("changed-standard-time", "standard", start.replace(str(NOW), str(NOW + 1)) + signed, "no-match", secret)
    case("base64-digit", "standard", start + signed[:-2] + "!=", "malformed", secret)
    case("base64", "standard", start + "v1,!*", "malformed", secret)
    case("short64", "standard", start + "v1,YQ==", "malformed", secret)
    case("v1a", "standard", start + "v1a," + signed[3:], "no-signature", secret)
    case("bad-key", "standard", start + signed, "bad-secret", secret + ";whsec_!")
    case("empty-key", "standard", start + signed, "bad-secret", "whsec_")
    case("custom", "standard", start + signed, "too-old", secret, now=NOW + 1, tolerance=0)
    case("future-standard", "standard", start + signed, "too-far-in-the-future", secret, now=NOW - 5, tolerance=4)
    return "\n".join(rows) + "\n"


if __name__ == "__main__":
    DEST.write_text(vectors(), encoding="ascii")
