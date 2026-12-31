// Key-value storage, queues (ADR 0015) and workflows (ADR 0019) built from
// actors: the client side, for MoonBit.
//
//   let store : @wasmkeep.KvClient = @wasmkeep.KvClient::new("kv", 8)
//   let jobs : @wasmkeep.QueueClient = @wasmkeep.QueueClient::new("queue/jobs")
//   let orders : @wasmkeep.WorkflowClient = @wasmkeep.WorkflowClient::new("orders")
//
//   let v = store.put("user:42", b"Ada")
//   match store.get("user:42") { Some(e) => ... e.value, e.version ...; None => ... }
//   try store.compare_and_set("user:42", Version(v), b"Ada L.") catch { Conflict => ... }
//
// The shard, queue and workflow classes are the Rust SDK's (deploy the
// components in examples/jobs, `kv` and `queue`, and a workflow class such
// as examples/workflows/orders); these clients speak their protocols
// (`/wasmkeep-kv/v1`, `/wasmkeep-queue/v1`, `/wasmkeep-workflow/v1`) over
// `actors.call`, byte for byte as the Rust clients do, so they share the
// same data. The framing and codecs are in the `wire` package.
//
// Keys are strings, sent as their UTF-8 bytes (what the shard hash and the
// byte order of a listing see). Every operation is one call (a list is one
// per shard), which holds this actor's event while it runs.

///|
pub using @wire {
  type KvEntry,
  type Expect,
  type QueueMessage,
  type Outcome,
  type Settlement,
  type DeadLetter,
  type WorkflowState,
  type WorkflowStatus,
}

///|
/// Why a key-value, queue or workflow operation failed. `message()` is the
/// Rust SDK's message for it.
pub(all) suberror ClientError {
  /// A conditional write found another version (or a key where it
  /// expected none).
  Conflict
  /// The key is longer than 1024 bytes.
  KeyTooLong
  /// No workflow instance with that id (never started, or gone).
  Unknown
  /// The workflow instance has finished, so it takes no more events.
  Finished
  /// The call itself failed, or the host answered that the request may have
  /// run: the outcome of a write is then not known (it may have applied).
  CallFailed(String)
  /// An unexpected status (the status, then the message); a malformed read
  /// counts as status 200. Uncertain writes raise CallFailed.
  Refused(Int, String)
}

///|
/// The Rust SDK's message for the error.
pub fn ClientError::message(self : ClientError) -> String {
  match self {
    Conflict => "conflict: the key changed"
    KeyTooLong => "key longer than \{@wire.max_key_len} bytes"
    Unknown => "no such workflow instance"
    Finished => "the workflow instance has finished"
    CallFailed(m) => m
    Refused(_, m) => m
  }
}

///|
pub impl Show for ClientError with output(self, logger) {
  logger.write_string(self.message())
}

///|
/// Calls address; a failed call raises CallFailed, worded as the Rust SDK's
/// wire::call. An answer of unknown outcome is a failed call too, not the
/// callee's refusal.
fn call_actor(
  address : String,
  verb : String,
  path : String,
  headers : Array[(String, String)],
  body : Bytes,
) -> (Int, Bytes) raise ClientError {
  let req : @actors.Request = { method_: verb, path, headers, body: body.to_fixedarray() }
  match @actors.call(address, req) {
    Ok(r) => {
      let status = r.status.reinterpret_as_int()
      let body = Bytes::from_array(r.body[:])
      if status != 200 && @wire.outcome_unknown(r.headers) {
        raise CallFailed("call to \{address} answered \{status} of unknown outcome: \{@wire.lossy(body)}")
      }
      (status, body)
    }
    Err(InvalidAddress(s)) => raise CallFailed("invalid address \{address}: \{s}")
    Err(Reentrant) => raise CallFailed("call to \{address} would re-enter an actor already in this call chain")
    Err(TooLarge) => raise CallFailed("call to \{address}: body too large")
    Err(Timeout) => raise CallFailed("call to \{address} timed out")
    Err(Failed(s)) => raise CallFailed("call to \{address} failed: \{s}")
  }
}

///|
fn now() -> UInt64 {
  now_ms().reinterpret_as_uint64()
}

// ---------------------------------------------------------------------- kv

///|
let kv_prefix = "/wasmkeep-kv/v1"

///|
// One per instance: lost with it (hibernation, a failed event, a deploy).
let read_cache : @wire.ReadCache = @wire.ReadCache::new(@wire.read_cache_entries, @wire.read_cache_bytes)

///|
/// Reaches the shards of one class (`<class>/shard-0` .. `shard-<n-1>`),
/// chosen by FNV-1a 64 of the key's bytes modulo n. Each shard keeps its
/// keys in its own database, so every operation on a key is strongly
/// consistent.
pub struct KvClient {
  priv class : String
  priv shards : UInt
  priv cache_ms : UInt64
}

///|
/// Keys spread over `shards` actors of `class` (at least one). Every
/// caller must use the same count.
pub fn KvClient::new(class : String, shards : Int) -> KvClient {
  { class, shards: if shards < 1 { 1 } else { shards.reinterpret_as_uint() }, cache_ms: 0 }
}

///|
/// The client, serving `get` from an in-memory cache in this actor's
/// instance when the entry was read less than `max_age_ms` ago. The
/// next get asks the shard for the expiry after a TTL write.
/// Other actors' writes show up within `max_age_ms`. It
/// holds at most 4096 entries and 4 MiB, and is lost with the instance.
pub fn KvClient::with_read_cache(self : KvClient, max_age_ms : Int64) -> KvClient {
  { ..self, cache_ms: if max_age_ms < 0 { 0 } else { max_age_ms.reinterpret_as_uint64() } }
}

///|
fn KvClient::shard(self : KvClient, index : UInt) -> String {
  "\{self.class}/shard-\{index}"
}

///|
fn KvClient::cache_key(self : KvClient, key : Bytes) -> Bytes {
  let b = Buffer()
  b.write_bytes(@utf8.encode(self.class))
  b.write_byte(b'\x00')
  b.write_bytes(key)
  b.to_bytes()
}

///|
fn KvClient::remember(self : KvClient, key : Bytes, sent : UInt64, entry : KvEntry?) -> Unit {
  if self.cache_ms > 0 {
    read_cache.insert(self.cache_key(key), sent, entry)
  }
}

///|
fn key_bytes(key : String) -> Bytes raise ClientError {
  let b = @utf8.encode(key)
  if b.length() > @wire.max_key_len {
    raise KeyTooLong
  }
  b
}

///|
fn refused(who : String, status : Int, body : Bytes, mutation~ : Bool = false) -> ClientError {
  if mutation && ![400, 403, 404, 405, 413, 501, 503].contains(status) {
    return CallFailed("\{who} answered \{status}: \{@wire.lossy(body)}")
  }
  Refused(status, "\{who} answered \{status}: \{@wire.lossy(body)}")
}

///|
fn bad_reply(who : String, mutation~ : Bool = false) -> ClientError {
  if mutation {
    return CallFailed("\{who} answered 200: malformed reply from \{who}")
  }
  Refused(200, "\{who} answered 200: malformed reply from \{who}")
}

///|
/// The entry at `key` (None if absent or expired), from the read cache if
/// one is set and fresh.
pub fn KvClient::get(self : KvClient, key : String) -> KvEntry? raise ClientError {
  if self.cache_ms > 0 {
    if read_cache.get(self.cache_key(@utf8.encode(key)), now(), self.cache_ms) is Some(hit) {
      return hit
    }
  }
  self.get_fresh(key)
}

///|
/// The entry at `key` (None if absent or expired), always asking the shard.
pub fn KvClient::get_fresh(self : KvClient, key : String) -> KvEntry? raise ClientError {
  let k = key_bytes(key)
  let address = self.shard(@wire.shard_for(k, self.shards))
  let sent = if self.cache_ms > 0 { now() } else { 0UL }
  let path = "\{kv_prefix}/k/\{@wire.hex(k)}"
  let (status, body) = call_actor(address, "GET", path, [], b"")
  let entry = match status {
    200 | 206 => {
      guard @wire.decode_entry(body) is Some(e) else { raise bad_reply("shard") }
      if status == 200 {
        Some(e)
      } else {
        // A legacy value fits only without its frame.
        let limit = 16UL << 20
        guard e.value.length() == 8 && @wire.Reader::new(e.value).u64() is Some(size) &&
          size > limit - 20 && size <= limit else { raise bad_reply("shard") }
        let headers = [("x-wasmkeep-kv-expect", e.version.to_string())]
        let (code, raw) = call_actor(address, "GET", path, headers, b"")
        guard code == 206 else { raise refused("shard", code, raw) }
        guard raw.length().to_uint64() == size else { raise bad_reply("shard") }
        Some({ ..e, value: raw })
      }
    }
    404 => None
    _ => raise refused("shard", status, body)
  }
  self.remember(k, sent, entry)
  entry
}

///|
/// Stores `value` at `key`; the new version. `expect` makes it conditional
/// (`Absent` or `Version(v)`: Conflict when it does not hold); `ttl_ms`
/// expires the key that long after the write, at once for 0 or less (never
/// unless given); `local_ack`
/// acknowledges it once committed on the shard's node, without waiting for
/// it to be durable (faster, but a node lost in that window loses it).
pub fn KvClient::put(
  self : KvClient,
  key : String,
  value : Bytes,
  expect~ : Expect = Any,
  ttl_ms? : Int64,
  local_ack~ : Bool = false,
) -> UInt64 raise ClientError {
  let k = key_bytes(key)
  let headers = [("x-wasmkeep-kv-expect", expect.encode()), ("x-wasmkeep-kv-durable", if local_ack { "0" } else { "1" })]
  let ttl : UInt64? = ttl_ms.map(fn(ms) { (if ms < 0 { 0L } else { ms }).reinterpret_as_uint64() })
  if ttl is Some(ms) {
    headers.push(("x-wasmkeep-kv-ttl-ms", ms.to_string()))
  }
  // Every write drops the key's cached entry before it is sent, so no
  // outcome leaves an older value cached.
  read_cache.remove(self.cache_key(k))
  let address = self.shard(@wire.shard_for(k, self.shards))
  let sent = if self.cache_ms > 0 { now() } else { 0UL }
  let (status, body) = call_actor(address, "PUT", "\{kv_prefix}/k/\{@wire.hex(k)}", headers, value)
  match status {
    200 => {
      guard body.length() == 8 && @wire.Reader::new(body).u64() is Some(version) && version != 0 else { raise bad_reply("shard", mutation=true) }
      if ttl is None {
        self.remember(k, sent, Some({ value, version, expires_at: 0 }))
      }
      version
    }
    409 => raise Conflict
    _ => raise refused("shard", status, body, mutation=true)
  }
}

///|
/// Stores `value` only if `key` meets `expected` (`Absent` or
/// `Version(v)`); Conflict otherwise.
pub fn KvClient::compare_and_set(
  self : KvClient,
  key : String,
  expected : Expect,
  value : Bytes,
) -> UInt64 raise ClientError {
  self.put(key, value, expect=expected)
}

///|
/// Removes `key`; true if it was there.
pub fn KvClient::delete(self : KvClient, key : String) -> Bool raise ClientError {
  self.delete_with(key, Any)
}

///|
/// Removes `key` only if it holds `version`; Conflict otherwise.
pub fn KvClient::delete_if(self : KvClient, key : String, version : UInt64) -> Bool raise ClientError {
  self.delete_with(key, Version(version))
}

///|
fn KvClient::delete_with(self : KvClient, key : String, expect : Expect) -> Bool raise ClientError {
  let k = key_bytes(key)
  read_cache.remove(self.cache_key(k))
  let address = self.shard(@wire.shard_for(k, self.shards))
  let headers = [("x-wasmkeep-kv-expect", expect.encode())]
  let sent = if self.cache_ms > 0 { now() } else { 0UL }
  let (status, body) = call_actor(address, "DELETE", "\{kv_prefix}/k/\{@wire.hex(k)}", headers, b"")
  match status {
    200 => {
      guard body.length() == 8 && @wire.Reader::new(body).u64() is Some(removed) && removed <= 1 else { raise bad_reply("shard", mutation=true) }
      self.remember(k, sent, None)
      removed == 1
    }
    409 => raise Conflict
    _ => raise refused("shard", status, body, mutation=true)
  }
}

///|
/// Up to `limit` keys starting with `prefix`, in byte order, after `after`
/// (exclusive: the last key of the previous page) when given. It asks every
/// shard (one call each): keep it for listings, not hot paths.
pub fn KvClient::list(
  self : KvClient,
  prefix : String,
  limit~ : Int = 1000,
  after? : String,
) -> Array[String] raise ClientError {
  let limit = if limit < 0 { 0U } else { limit.reinterpret_as_uint() }
  let mut path = "\{kv_prefix}/list?prefix=\{@wire.hex(@utf8.encode(prefix))}&limit=\{limit}"
  if after is Some(a) {
    path = path + "&after=\{@wire.hex(@utf8.encode(a))}"
  }
  let all = []
  for index in 0U..<self.shards {
    let (status, body) = call_actor(self.shard(index), "GET", path, [], b"")
    if status != 200 {
      raise refused("shard", status, body)
    }
    guard @wire.decode_keys(body) is Some(keys) else { raise bad_reply("shard") }
    all.push_iter(keys.iter())
  }
  @wire.merge_keys(all, limit).map(fn(k) { @utf8.decode_lossy(k) })
}

// ------------------------------------------------------------------- queue

///|
let queue_prefix = "/wasmkeep-queue/v1"

///|
/// The path a push delivery arrives on, at the consumer.
pub let deliver_path : String = "/wasmkeep-queue/v1/deliver"

///|
/// The header the host sets on calls between actors: the caller's address.
/// A delivery without it came from outside.
pub let caller_header : String = "x-wasmkeep-caller"

///|
/// A queue's counts by state.
pub(all) struct QueueStats {
  /// Visible now; the next lease or delivery takes them.
  ready : UInt64
  /// Sent with a delay that has not passed.
  delayed : UInt64
  /// Leased and not yet acked, or waiting for a retry.
  in_flight : UInt64
  /// In the dead-letter table.
  dead : UInt64
} derive(Eq, Debug)

///|
/// Reaches one queue actor: the Rust SDK's queue, deployed from
/// examples/jobs/queue. A message may be delivered more than once (a lost
/// ack, a lease that ran out, a failover), with the same id: record the ids
/// you handled when a duplicate would matter.
pub struct QueueClient {
  priv address : String
}

///|
/// The queue at `address` (`class/name`).
pub fn QueueClient::new(address : String) -> QueueClient {
  { address, }
}

///|
fn QueueClient::exchange(
  self : QueueClient,
  verb : String,
  path : String,
  headers : Array[(String, String)],
  body : Bytes,
) -> Bytes raise ClientError {
  let (status, reply) = call_actor(self.address, verb, path, headers, body)
  if status != 200 {
    // What 0.27 added is under /dead/: this is an older class's answer to it.
    let old = status == 404 && path.has_prefix("\{queue_prefix}/dead/") && reply == b"not a queue operation\n"
    raise refused("queue", status, if old { @utf8.encode(before_0_27) } else { reply }, mutation=verb == "POST")
  }
  reply
}

///|
/// Queues `body`, visible after `delay_ms`; its id once it is durable.
pub fn QueueClient::send(self : QueueClient, body : Bytes, delay_ms~ : Int64 = 0) -> UInt64 raise ClientError {
  self.send_with([body], delay_ms)[0]
}

///|
/// Queues several messages (at most 1000: the queue refuses more) in one
/// durable write; their ids, in order. All or none are queued.
pub fn QueueClient::send_batch(self : QueueClient, bodies : Array[Bytes]) -> Array[UInt64] raise ClientError {
  self.send_with(bodies, 0)
}

///|
fn QueueClient::send_with(self : QueueClient, bodies : Array[Bytes], delay_ms : Int64) -> Array[UInt64] raise ClientError {
  let delay = if delay_ms < 0 { 0L } else { delay_ms }
  let reply = self.exchange(
    "POST",
    "\{queue_prefix}/send",
    [("x-wasmkeep-queue-delay-ms", delay.to_string())],
    @wire.encode_bodies(bodies),
  )
  guard @wire.decode_counts(reply) is Some(ids) && ids.length() == bodies.length() && !ids.contains(0UL) else {
    raise bad_reply("queue", mutation=true)
  }
  ids
}

///|
/// Leases up to `max` visible messages for `visibility_ms`.
pub fn QueueClient::lease(
  self : QueueClient,
  max~ : Int = 1,
  visibility_ms~ : Int64 = 30000,
) -> Array[QueueMessage] raise ClientError {
  let max = if max < 0 { 0 } else { max }
  let visibility = if visibility_ms < 0 { 0L } else { visibility_ms }
  let reply = self.exchange("POST", "\{queue_prefix}/lease?max=\{max}&visibility_ms=\{visibility}", [], b"")
  guard @wire.decode_messages(reply) is Some(messages) && messages.length() <= max && messages.all(fn(m) { m.id != 0 && m.attempt != 0 }) else { raise bad_reply("queue", mutation=true) }
  messages
}

///|
/// Settles several leased messages in one call; one flag per item, true
/// where the lease was current.
pub fn QueueClient::settle(self : QueueClient, items : Array[Settlement]) -> Array[Bool] raise ClientError {
  let reply = self.exchange("POST", "\{queue_prefix}/settle", [], @wire.encode_settlements(items))
  guard @wire.decode_counts(reply) is Some(counts) && counts.length() == items.length() && counts.all(fn(n) { n <= 1 }) else { raise bad_reply("queue", mutation=true) }
  counts.map(fn(c) { c == 1 })
}

///|
fn QueueClient::settle_one(self : QueueClient, id : UInt64, attempt : UInt, outcome : Outcome) -> Bool raise ClientError {
  let flags = self.settle([{ id, attempt, outcome }])
  flags.length() > 0 && flags[0]
}

///|
/// Deletes a leased message; false if this lease is no longer current (it
/// expired or was already settled).
pub fn QueueClient::ack(self : QueueClient, id : UInt64, attempt : UInt) -> Bool raise ClientError {
  self.settle_one(id, attempt, Ack)
}

///|
/// Makes a leased message visible again after the queue's backoff; false if
/// this lease is no longer current.
pub fn QueueClient::retry(self : QueueClient, id : UInt64, attempt : UInt) -> Bool raise ClientError {
  self.settle_one(id, attempt, Retry)
}

///|
/// Makes a leased message visible again after `delay_ms`; false if this
/// lease is no longer current.
pub fn QueueClient::retry_after(
  self : QueueClient,
  id : UInt64,
  attempt : UInt,
  delay_ms : UInt64,
) -> Bool raise ClientError {
  self.settle_one(id, attempt, RetryAfter(delay_ms))
}

///|
/// The queue's counts: ready, delayed, in flight and dead.
pub fn QueueClient::stats(self : QueueClient) -> QueueStats raise ClientError {
  let reply = self.exchange("GET", "\{queue_prefix}/stats", [], b"")
  guard @wire.decode_counts(reply) is Some(c) && c.length() == 4 else { raise bad_reply("queue") }
  { ready: c[0], delayed: c[1], in_flight: c[2], dead: c[3] }
}

///|
/// The oldest `limit` dead-lettered messages.
pub fn QueueClient::dead_letters(self : QueueClient, limit~ : Int = 100) -> Array[DeadLetter] raise ClientError {
  let limit = if limit < 0 { 0 } else { limit }
  let reply = self.exchange("GET", "\{queue_prefix}/dead?limit=\{limit}", [], b"")
  guard @wire.decode_dead(reply) is Some(dead) else { raise bad_reply("queue") }
  dead
}

///|
let before_0_27 = "the queue's class is built with an SDK before 0.27, which cannot do this: build it again and deploy it"

///|
/// The dead letters after the one of (`failed_at`, `id`), oldest first: at
/// most `limit` (1 or more), and fewer when their bodies fill a call. From
/// `0, 0` they are all there; an empty page is the end. One that comes meanwhile
/// can be before the place: to follow new ones, start again from `0, 0`. A queue
/// whose class is built with an SDK before 0.27 refuses this.
pub fn QueueClient::dead_letters_after(
  self : QueueClient,
  failed_at : UInt64,
  id : UInt64,
  limit~ : Int = 100,
) -> Array[DeadLetter] raise ClientError {
  guard limit > 0 else { // A page of none would look like the end.
    raise Refused(400, "queue answered 400: a page of dead letters has a limit of at least 1")
  }
  let reply = self.exchange("GET", "\{queue_prefix}/dead/page?failed_at=\{failed_at}&id=\{id}&limit=\{limit}", [], b"")
  guard @wire.decode_dead(reply, page=true) is Some(dead) else { raise bad_reply("queue") }
  dead
}

///|
/// Deletes dead letters (at most 1000) in one durable write; one flag per id,
/// true where it was there. A queue whose class is built with an SDK before
/// 0.27 refuses this.
pub fn QueueClient::delete_dead_letters(self : QueueClient, ids : Array[UInt64]) -> Array[Bool] raise ClientError {
  let reply = self.exchange("POST", "\{queue_prefix}/dead/delete", [], @wire.encode_counts(ids))
  guard @wire.decode_counts(reply) is Some(counts) && counts.length() == ids.length() && counts.all(fn(n) { n <= 1 }) else { raise bad_reply("queue", mutation=true) }
  counts.map(fn(n) { n == 1 })
}

///|
/// Whether `req` is a push delivery from a queue: answer it with
/// `handle_delivery`.
pub fn is_delivery(req : Request) -> Bool {
  req.method_ == "POST" && req.path == deliver_path
}

///|
/// Answers a push delivery. `handle(queue, message)` gets the sending
/// queue's address (`tenant/class/name`) and each message, and returns its
/// `Outcome`. Deliveries from outside clients (without the caller header)
/// get 403, a malformed body 400; otherwise 200 with one settlement per
/// message. If `handle` raises, the event fails and the queue retries the
/// whole batch with its backoff. Record handled ids in this actor's
/// database, in the same event, when a duplicate delivery would matter.
pub fn handle_delivery(req : Request, handle : (String, QueueMessage) -> Outcome raise) -> Response raise {
  guard req.header(caller_header) is Some(caller) && caller != "" else {
    return reply(403, "deliveries come from queue actors\n")
  }
  guard @wire.decode_messages(req.body()) is Some(messages) else { return reply(400, "malformed delivery\n") }
  let outcomes : Array[Settlement] = []
  for m in messages {
    outcomes.push({ id: m.id, attempt: m.attempt, outcome: handle(caller, m) })
  }
  reply_bytes(200, "application/octet-stream", @wire.encode_settlements(outcomes))
}

// ---------------------------------------------------------------- workflow

///|
let workflow_prefix = "/wasmkeep-workflow/v1"

///|
/// Starts and follows instances (`<class>/<id>`) of one workflow class: the
/// Rust SDK's runner, deployed from a class such as
/// examples/workflows/orders. A start only records: the instance runs in its
/// own event right after, never inside the caller's call.
pub struct WorkflowClient {
  priv class : String
}

///|
/// Instances of the workflow class `class`.
pub fn WorkflowClient::new(class : String) -> WorkflowClient {
  { class, }
}

///|
fn WorkflowClient::exchange(
  self : WorkflowClient,
  id : String,
  verb : String,
  path : String,
  body : Bytes,
) -> Bytes raise ClientError {
  let (status, reply) = call_actor("\{self.class}/\{id}", verb, path, [], body)
  match status {
    200 => reply
    404 => raise Unknown
    409 => raise Finished
    _ => raise Refused(status, "refused (\{status}): \{@wire.lossy(reply)}")
  }
}

///|
fn WorkflowClient::with_status(
  self : WorkflowClient,
  id : String,
  verb : String,
  path : String,
  body : Bytes,
) -> WorkflowStatus raise ClientError {
  guard @wire.decode_status(self.exchange(id, verb, path, body)) is Some(s) else {
    // The 200 of a start or a cancel says that it was carried out: no refusal.
    if verb != "GET" {
      raise CallFailed("workflow answered 200: malformed status")
    }
    raise Refused(200, "refused (200): malformed status")
  }
  s
}

///|
/// Starts instance `id` with `input`, or gives its status if it exists (a
/// start is idempotent while the instance is kept).
pub fn WorkflowClient::start(self : WorkflowClient, id : String, input : Bytes) -> WorkflowStatus raise ClientError {
  self.with_status(id, "POST", "\{workflow_prefix}/start", input)
}

///|
/// The instance's status; Unknown if there is none.
pub fn WorkflowClient::status(self : WorkflowClient, id : String) -> WorkflowStatus raise ClientError {
  self.with_status(id, "GET", "\{workflow_prefix}/status", b"")
}

///|
/// Delivers event `name` with `payload`: recorded durably, then the instance
/// runs. Unknown if it was never started, Finished if it has finished.
pub fn WorkflowClient::send_event(
  self : WorkflowClient,
  id : String,
  name : String,
  payload~ : Bytes = b"",
) -> Unit raise ClientError {
  self.exchange(id, "POST", "\{workflow_prefix}/event?name=\{@wire.hex(@utf8.encode(name))}", payload) |> ignore
}

///|
/// Cancels the instance: it runs no further step (one running now finishes
/// first). Gives its status; a finished one is unchanged.
pub fn WorkflowClient::cancel(self : WorkflowClient, id : String) -> WorkflowStatus raise ClientError {
  self.with_status(id, "POST", "\{workflow_prefix}/cancel", b"")
}
