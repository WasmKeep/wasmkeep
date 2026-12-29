# An app's own S3 bucket

Use this connection when another program needs the objects too.
An actor can read an existing invoice. A front can give a browser a
link to upload a photo. The app supplies the bucket and its credentials.
The objects stay there when the actor or the app is deleted.

For private storage that follows one actor, use [files](files.md).
Never give a connection access to a cluster bucket.

## Set up the binding

Declare the binding in the [project file](project-file.md).

```toml
[connections.photos]
kind = "s3"
classes = ["albums", "_front"]
```

Each listed class and the front can use every key under this prefix.
Grant only the permissions they need at the provider. Use a separate
bucket and a separate access key. Set the URL as a sealed secret with
`wasmkeep secrets set --connection photos`. Supply this form as the value.

```text
s3://KEY_ID:SECRET@s3.eu-west-1.amazonaws.com/my-bucket/images?region=eu-west-1
```

The region is required. A port and a prefix are optional. Leave the key
ID and secret as issued, including any `/` and `+` in the secret. There is
only one `@`. Write `%40` in a prefix. The default is `style=path`.
Add `&style=host` to put the bucket name before the host instead.
Give the endpoint without the bucket name in either case.

The node adds `images/` to each key in this example. Pass the key as text.
A space, a plus and a percent sign are distinct. Slashes stay as given.
The key `a//b` names one object. A segment equal to `.` or `..` is refused.
The whole key must fit in 1,024 UTF-8 bytes. The configured prefix can
take up to 512 bytes including its trailing slash.

The node uses only the credentials in the URL. Guest code cannot read
the URL with `env.get`. The node checks the address each time it connects
and before it signs a link. It verifies TLS and never follows a redirect.
Use the right regional endpoint. Private addresses and plain HTTP
(`s3+http://`) need an explicit
[connection allowance](connections.md#where-a-bindings-credentials-may-go-allow-connection).
A binding can narrow what the node allows.

## Read and write

The same [seven calls](reference/api.md#interface-connects3) work in
actors and fronts. Each takes a binding name first.

| Call | What comes back |
| --- | --- |
| `head` | Size, content type, ETag and modification time in milliseconds. Only size is required. A missing object gives no value. |
| `get` | The metadata and bytes, or no value. A range takes a zero-based offset and a length. Size still describes the whole object. |
| `put` | The ETag if supplied. The default type is `application/octet-stream`. An ordinary put replaces the object. |
| `delete` | Success even if the key was absent. |
| `list` | A page of keys with sizes and optional ETags and times. Pass a relative prefix. Pass `next` as `after` until there is no next key. |
| `link_download` | A URL for one key and the GET method. It can specify the response content type and disposition. |
| `link_upload` | A URL for one key and the PUT method. Supply the exact length and content type. |

For example, read two bytes from an object with a Rust actor or front.

```rust
use wasmkeep_sdk::s3;

let options = s3::GetOptions {
    range: Some(s3::ByteRange { offset: 1, length: 2 }),
    ..Default::default()
};
let part = s3::get_with("photos", "cat.jpg", &options)?;
```

### Conditional writes

Some providers accept a condition and ignore it. Check both conditions
with a test key before you enable them. Create an object. Try to create it
again with `If-None-Match: *`. Then try a replacement with an incorrect
`If-Match`. Both must fail and leave the old bytes intact. A replacement
with the current ETag must succeed. Repeat these checks if you change
providers.

Once verified, add `conditional-writes = true` to `[connections.photos]`.
The node refuses either condition without this setting. It checks the
setting on every call. It cannot tell from a successful PUT whether the
provider honored the condition.

```ts
import * as s3 from "@wasmkeep/sdk/s3";

const tag = s3.put("photos", "cat.jpg", bytes, {
  contentType: "image/jpeg", ifAbsent: true,
});
if (tag) {
  s3.put("photos", "cat.jpg", edited, { contentType: "image/jpeg", ifMatch: tag });
}
```

Choose one condition. Keep the quotes in the ETag. Never substitute an
empty string for a missing ETag. A failed condition gives `conflict`.

### Links

A download lasts five minutes by default. An upload lasts fifteen.
Set `seconds` from 1 to 3,600. For uploads, first verify that the provider
rejects a different body length and type. Then add `signed-size = true`
to the binding. Upload links are disabled by default.

```python
from wasmkeep import s3

url = s3.link_upload("photos", "video.mp4", size=size, content_type="video/mp4")
```

Send the exact content type and length with the PUT. The browser talks
directly to the provider. Its transfer bypasses the app's class checks,
body budget and circuit breaker. A link reveals the endpoint, bucket,
key and access key ID. Treat it as a secret. Anyone who holds it can
reuse it until expiry. Each upload overwrites that key. Rotating the
binding leaves issued links valid. Revoke the old key at the provider
to end them early.

## Limits and failures

A call carries a whole body of at most 16 MiB. There are no streams.
Use ranges for larger reads, or a link for a direct transfer.
`max-bytes` can lower the body limit. The key and text options together
have a separate 16 KiB limit. A page holds at most 1,000 keys, subject
to `max-rows`.

The node splits 256 MiB of S3 body space equally among its apps.
Calls reserve bytes once they have a connection. A put reserves its
body length. A list can use up to 8 MiB.

A range read reserves the smaller of the requested length and
`max-bytes`. If the provider ignores the range, its whole reply must
fit that limit. Whole reads and lists reserve the length in the reply
headers. Without a length, they reserve each chunk as it arrives.
No extra request is needed. A busy app or node can answer
`unavailable` even after a read starts.

A range starting at or past the object size can return empty bytes
with the size alone. A 416 that reports an in-bounds offset or
conflicting sizes gives `bucket` with code `UnexpectedAnswer`. The
node never uses error-document headers as object metadata. An invalid
listing truncation flag or unknown key encoding also gives
`UnexpectedAnswer`.

The usual [pool and call limits](connections.md#pools) apply.
The default timeout is five seconds within the event deadline.
Each write gets a fresh connection. After a successful PUT or DELETE
status, a stalled response body cannot change the result. The node
closes a connection with an unread body.

- `unavailable` is safe to repeat with backoff. This includes a broken
  read, a busy node and an incomplete bucket check.
- `unknown-outcome` means a write may have arrived. This includes a
  deadline after submission before the status arrives. Check the key
  and its ETag before retrying.
  A conflict on a second create can be your first write.
- `bucket` gives the HTTP status and a short code. Only the node logs
  the provider's message, at debug level. It masks the access key ID
  and secret. The usual limits on server error logs apply.
- `too-large` means a limit was exceeded. `not-allowed` includes a
  missing grant or opt-in.

A write and an actor's state change are separate. A late write can
finish after an actor moves. Use a new key per version. Record the work
in a durable row, upload from an alarm and then mark the row done.

## Keeping cluster data separate

The node checks the binding before its first use, even for a link.
Calls share the check and wait at most five seconds. A rotated secret
requires a fresh check on each node. The CLI also checks at
`secrets set` where it can reach the endpoint.

The node refuses its own endpoint and bucket. It first ensures that
`wasmkeep-cluster` exists under its cluster prefix. It uses the binding
to read the first 64 bytes there and at the bucket root. A cluster
marker rules out that bucket. A 403, a 404 or unrelated content can
pass.

The node asks for one page of up to 1,000 keys under the binding prefix.
It skips keys the cluster store cannot represent exactly, such as
`photos/` and `a//b`. It checks only the first key it can represent,
including the prefix. A denied listing, a page with no such key or a
key absent from the cluster bucket passes this check.

If the size and ETag both match, the node refuses the binding.
If either differs, a node may have rewritten the object since the
listing. The binding stays unavailable until the next attempt checks
again. A missing ETag, missing reply or server error has the same effect.

These checks cannot detect every alias. A key may allow only writes,
or deny both marker reads and listing. Another cluster may use an
unknown prefix. Keep cluster credentials out of app secrets. Restrict
the app's key at the provider to its own bucket.

Upgrade the serving nodes before deploying a guest that uses S3.
Existing guests need no change.
