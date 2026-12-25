// The app class of the jobs example, in MoonBit: an HTTP API over the
// MoonBit SDK's key-value, queue and workflow clients, and the consumer the
// `jobs` queue pushes to. It talks to the Rust shard and queue classes of
// examples/jobs (`kv` and `queue`) and must be deployed as class `app`:
// `queue/jobs` delivers to `app/worker`. The routes and bodies are
// examples/ts-jobs's.
//
// Key-value (keys spread over 4 shards of class `kv`):
//
// - `GET /kv/<key>`: the value, with its version in `etag`; 404 if absent.
//   `?cached=1` reads through this actor's 60 s read cache.
// - `PUT /kv/<key>`: stores the body and answers the new version.
//   `if-match: <version>` or `if-none-match: *` make it a compare-and-set
//   (409 when it does not hold); `?ttl_ms=N` expires it.
// - `DELETE /kv/<key>`: 200 if it was there, 404 otherwise; with
//   `if-match: <version>`, only if it holds that version (409 otherwise).
// - `GET /kv?prefix=P`: the keys starting with `P`, one per line.
//
// Queues (actors of class `queue`):
//
// - `POST /jobs`: queues the body on `queue/jobs`, which pushes it to
//   `app/worker`. The worker stores the body in upper case at key
//   `job:<id>`; a body starting with `fail` asks for a retry every time, so
//   it ends in the dead-letter table after three attempts.
// - `GET /jobs/stats`, `GET /jobs/dead`: counts and dead letters.
// - `POST /inbox`: queues the body on `queue/inbox`, a pull queue.
// - `POST /inbox/batch`: queues each line of the body, in one write;
//   answers their ids, one per line.
// - `POST /inbox/lease?visibility_ms=N&max=M`: leases up to `M` (default
//   one) messages, answered as `<id> <attempt> <body>` lines.
// - `POST /inbox/ack?id=I&attempt=A`: 200 if that lease was current, 409
//   if it ran out (the message was leased again) or was settled.
//
// Workflows (instances of the Rust `orders` workflow class of
// examples/workflows, which calls its `ledger` class), as
// examples/workflows/app:
//
// - `POST /orders/<id>`: starts order `<id>` with the body as its input;
//   answers its status. Starting an id again answers the existing order's.
// - `GET /orders/<id>`: its status, one `key: value` per line; 404 if there
//   is none.
// - `POST /orders/<id>/approve`: delivers the `approved` event, then
//   answers the status (409 if the order has finished).
// - `POST /orders/<id>/cancel`: cancels it; answers its status.

///|
pub let actor : @wasmkeep.Actor = @wasmkeep.Actor::new(fetch~)

///|
/// Keys over 4 shards, with a 60 s read cache: `get` may use it, writes
/// through this client update it, `get_fresh` skips it.
let store : @wasmkeep.KvClient = @wasmkeep.KvClient::new("kv", 4).with_read_cache(60000)

///|
let jobs : @wasmkeep.QueueClient = @wasmkeep.QueueClient::new("queue/jobs")

///|
let inbox : @wasmkeep.QueueClient = @wasmkeep.QueueClient::new("queue/inbox")

///|
let orders : @wasmkeep.WorkflowClient = @wasmkeep.WorkflowClient::new("orders")

///|
/// The value of `name` in the path's query (`?a=1&b=2`).
fn param(path : String, name : String) -> String? {
  guard path.find("?") is Some(q) else { return None }
  for pair in path.view(start_offset=q + 1).split("&") {
    let parts = pair.split("=").collect()
    // As the TypeScript app's split("="): up to the next '='.
    if parts.length() > 0 && parts[0] == name {
      return Some(if parts.length() > 1 { parts[1].to_string() } else { "" })
    }
  }
  None
}

///|
/// A non-negative integer, if `s` is one.
fn number(s : String?) -> UInt64? {
  guard s is Some(s) && s.length() > 0 else { return None }
  let mut v : UInt64 = 0
  for c in s {
    guard c >= '0' && c <= '9' && v <= 1844674407370955160 else { return None }
    let d = (c.to_int() - '0'.to_int()).to_uint64()
    guard v * 10 + d >= v * 10 else { return None }
    v = v * 10 + d
  }
  Some(v)
}

///|
fn text(status : Int, body : String) -> @wasmkeep.Response {
  @wasmkeep.reply(status, body)
}

///|
fn failure(e : Error) -> @wasmkeep.Response {
  match e {
    @wasmkeep.ClientError::Conflict => text(409, "the key changed\n")
    @wasmkeep.ClientError::Unknown => text(404, "no such order\n")
    @wasmkeep.ClientError::Finished => text(409, "the order has finished\n")
    @wasmkeep.ClientError::KeyTooLong => text(502, "key longer than 1024 bytes\n")
    @wasmkeep.ClientError::CallFailed(m) => text(502, "\{m}\n")
    @wasmkeep.ClientError::Refused(_, m) => text(502, "\{m}\n")
    Failure(m) => text(502, "\{m}\n")
    e => text(502, "\{e}\n")
  }
}

///|
fn kv_route(req : @wasmkeep.Request, key : String) -> @wasmkeep.Response raise {
  let version = match req.header("if-match") {
    Some(m) =>
      match number(Some(m.replace_all(old="\"", new=""))) {
        Some(v) => Some(v)
        None => return text(400, "if-match is not a version\n")
      }
    None => None
  }
  match req.method_ {
    "GET" => {
      let entry = if param(req.path, "cached") == Some("1") {
        store.get(key)
      } else {
        store.get_fresh(key)
      }
      match entry {
        Some(e) =>
          @wasmkeep.reply_bytes(200, "application/octet-stream", e.value).with_header("etag", e.version.to_string())
        None => text(404, "no such key\n")
      }
    }
    "PUT" => {
      let expect : @wasmkeep.Expect = match version {
        Some(v) => Version(v)
        None => if req.header("if-none-match") == Some("*") { Absent } else { Any }
      }
      let ttl_ms = number(param(req.path, "ttl_ms")).map(fn(ms) { ms.reinterpret_as_int64() })
      let v = store.put(key, req.body(), expect~, ttl_ms?)
      text(200, "\{v}\n").with_header("etag", v.to_string())
    }
    "DELETE" => {
      let removed = match version {
        Some(v) => store.delete_if(key, v)
        None => store.delete(key)
      }
      if removed {
        text(200, "deleted\n")
      } else {
        text(404, "no such key\n")
      }
    }
    _ => text(405, "use GET, PUT or DELETE\n")
  }
}

///|
fn list(path : String) -> @wasmkeep.Response raise {
  let out = StringBuilder::new()
  for k in store.list(param(path, "prefix").unwrap_or(""), limit=1000) {
    out.write_string(k + "\n")
  }
  text(200, out.to_string())
}

///|
fn send(q : @wasmkeep.QueueClient, req : @wasmkeep.Request) -> @wasmkeep.Response raise {
  text(200, "\{q.send(req.body())}\n")
}

///|
fn send_batch(req : @wasmkeep.Request) -> @wasmkeep.Response raise {
  let bodies = []
  for line in req.text().split("\n") {
    if line.length() > 0 {
      bodies.push(@utf8.encode(line.to_string()))
    }
  }
  let out = StringBuilder::new()
  for id in inbox.send_batch(bodies) {
    out.write_string("\{id}\n")
  }
  text(200, out.to_string())
}

///|
fn lease(path : String) -> @wasmkeep.Response raise {
  let max = number(param(path, "max")).unwrap_or(1)
  let visibility = number(param(path, "visibility_ms")).unwrap_or(30000)
  let max = if max > 0x7fff_ffff { 0x7fff_ffff } else { max.to_int() }
  let out = StringBuilder::new()
  for m in inbox.lease(max~, visibility_ms=visibility.reinterpret_as_int64()) {
    out.write_string("\{m.id} \{m.attempt} \{@utf8.decode_lossy(m.body)}\n")
  }
  text(200, out.to_string())
}

///|
fn ack(path : String) -> @wasmkeep.Response raise {
  guard number(param(path, "id")) is Some(id) &&
    number(param(path, "attempt")) is Some(attempt) &&
    attempt <= 0xffff_ffff else {
    return text(400, "give id and attempt\n")
  }
  if inbox.ack(id, attempt.to_uint()) {
    text(200, "acked\n")
  } else {
    text(409, "that lease is no longer current\n")
  }
}

///|
fn stats(q : @wasmkeep.QueueClient) -> @wasmkeep.Response raise {
  let s = q.stats()
  text(200, "ready=\{s.ready} delayed=\{s.delayed} in_flight=\{s.in_flight} dead=\{s.dead}\n")
}

///|
fn dead(q : @wasmkeep.QueueClient) -> @wasmkeep.Response raise {
  let out = StringBuilder::new()
  for d in q.dead_letters(limit=100) {
    out.write_string("\{d.message.id} \{d.message.attempt} \{d.reason}\n")
  }
  text(200, out.to_string())
}

///|
/// The worker: one outcome per pushed job. Writing `job:<id>` is
/// idempotent, so a duplicate delivery does no harm.
fn work(_queue : String, m : @wasmkeep.QueueMessage) -> @wasmkeep.Outcome {
  let body = @utf8.decode_lossy(m.body)
  if body.has_prefix("fail") {
    return Retry
  }
  try store.put("job:\{m.id}", @utf8.encode(body.to_upper())) catch {
    _ => Retry
  } noraise {
    _ => Ack
  }
}

///|
/// A status as examples/workflows/app shows it: `key: value` lines.
fn show(s : @wasmkeep.WorkflowStatus) -> @wasmkeep.Response {
  let out = StringBuilder::new()
  out.write_string("state: \{s.state.name()}\npositions: \{s.positions}\n")
  if s.wake_at is Some(at) {
    out.write_string("wake_at: \{at}\n")
  }
  if s.waiting_for.length() > 0 {
    out.write_string("waiting_for: \{s.waiting_for.join(",")}\n")
  }
  if s.output is Some(output) {
    out.write_string("output: \{@utf8.decode_lossy(output)}\n")
  }
  if s.error is Some(error) {
    out.write_string("error: \{error}\n")
  }
  text(200, out.to_string())
}

///|
/// `rest` is what follows `/orders/`: `<id>` or `<id>/<action>`.
fn order_route(req : @wasmkeep.Request, rest : String) -> @wasmkeep.Response raise {
  let (id, action) = match rest.find("/") {
    Some(i) => (rest.view(end_offset=i).to_string(), Some(rest.view(start_offset=i + 1).to_string()))
    None => (rest, None)
  }
  if id.length() == 0 {
    return text(404, "see the README for routes\n")
  }
  let status = match (req.method_, action) {
    ("POST", None) => orders.start(id, req.body())
    ("GET", None) => orders.status(id)
    ("POST", Some("approve")) => {
      orders.send_event(id, "approved")
      orders.status(id)
    }
    ("POST", Some("cancel")) => orders.cancel(id)
    _ => return text(404, "see the README for routes\n")
  }
  show(status)
}

///|
fn route(req : @wasmkeep.Request) -> @wasmkeep.Response raise {
  if @wasmkeep.is_delivery(req) {
    return @wasmkeep.handle_delivery(req, fn(queue, m) { work(queue, m) })
  }
  let path = match req.path.find("?") {
    Some(q) => req.path.view(end_offset=q).to_string()
    None => req.path
  }
  match (req.method_, path) {
    ("GET", "/kv") => list(req.path)
    (_, p) if p.has_prefix("/kv/") && p.length() > 4 => kv_route(req, p.view(start_offset=4).to_string())
    ("POST", "/jobs") => send(jobs, req)
    ("GET", "/jobs/stats") => stats(jobs)
    ("GET", "/jobs/dead") => dead(jobs)
    ("POST", "/inbox") => send(inbox, req)
    ("POST", "/inbox/batch") => send_batch(req)
    ("GET", "/inbox/stats") => stats(inbox)
    ("POST", "/inbox/lease") => lease(req.path)
    ("POST", "/inbox/ack") => ack(req.path)
    (_, p) if p.has_prefix("/orders/") => order_route(req, p.view(start_offset=8).to_string())
    _ => text(404, "see the README for routes\n")
  }
}

///|
fn fetch(req : @wasmkeep.Request) -> @wasmkeep.Response raise {
  route(req) catch {
    e => failure(e)
  }
}
