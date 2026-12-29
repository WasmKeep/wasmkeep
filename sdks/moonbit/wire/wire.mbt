// Internal to the MoonBit SDK: the small binary framing the key-value,
// queue and workflow clients speak with the actors that hold the data (the
// Rust SDK's wire.rs, byte for byte): unsigned integers as 8 bytes
// big-endian, byte strings as a 4-byte big-endian length then the bytes.
// Also the codec of each message, the FNV-1a shard hash, the read cache and
// the workflow status codec. The shapes follow the protocols in ADR 0015 and
// ADR 0019.
//
// Pure: no host imports, so `moon test` runs it (sdks/moonbit/test/run.sh).

// ------------------------------------------------------------------ framing

///|
/// Appends to a growing buffer.
pub struct Writer {
  priv buf : Buffer
}

///|
pub fn Writer::new() -> Writer {
  { buf: Buffer() }
}

///|
/// `v` as 8 bytes, big-endian.
pub fn Writer::u64(self : Writer, v : UInt64) -> Writer {
  for i in 0..<8 {
    self.buf.write_byte((v >> (56 - 8 * i)).to_byte())
  }
  self
}

///|
/// `v`'s length as 4 bytes, big-endian, then `v`. Bodies are capped at
/// 16 MB by `actors.call`, so a length always fits.
pub fn Writer::bytes(self : Writer, v : Bytes) -> Writer {
  let n = v.length().reinterpret_as_uint()
  for i in 0..<4 {
    self.buf.write_byte((n >> (24 - 8 * i)).to_byte())
  }
  self.buf.write_bytes(v)
  self
}

///|
/// What was written.
pub fn Writer::finish(self : Writer) -> Bytes {
  self.buf.to_bytes()
}

///|
/// Reads what Writer wrote. Every read fails (None) past the end.
pub struct Reader {
  priv data : Bytes
  priv mut at : Int
}

///|
pub fn Reader::new(data : Bytes) -> Reader {
  { data, at: 0 }
}

///|
/// 8 bytes, big-endian.
pub fn Reader::u64(self : Reader) -> UInt64? {
  if self.data.length() - self.at < 8 {
    return None
  }
  let mut v : UInt64 = 0
  for i in 0..<8 {
    v = (v << 8) | self.data[self.at + i].to_uint64()
  }
  self.at += 8
  Some(v)
}

///|
/// A length-prefixed byte string, copied out. A length past the end fails
/// rather than truncating.
pub fn Reader::bytes(self : Reader) -> Bytes? {
  if self.data.length() - self.at < 4 {
    return None
  }
  let mut n : UInt64 = 0
  for i in 0..<4 {
    n = (n << 8) | self.data[self.at + i].to_uint64()
  }
  let left = (self.data.length() - self.at - 4).to_uint64()
  if n > left {
    return None
  }
  let start = self.at + 4
  let end = start + n.to_int()
  self.at = end
  Some(self.data[start:end].to_owned())
}

///|
/// How many bytes are left.
pub fn Reader::left(self : Reader) -> Int {
  self.data.length() - self.at
}

///|
/// Whether everything was read.
pub fn Reader::is_empty(self : Reader) -> Bool {
  self.at == self.data.length()
}

///|
/// Lowercase hex, two digits per byte, so any key fits in a path segment.
pub fn hex(data : Bytes) -> String {
  let digits = "0123456789abcdef"
  let out = StringBuilder::new()
  for b in data {
    let c = b.to_int()
    out.write_char(digits[c >> 4].to_int().unsafe_to_char())
    out.write_char(digits[c & 15].to_int().unsafe_to_char())
  }
  out.to_string()
}

///|
/// Whether `data` is valid UTF-8 (Rust's `String::from_utf8`): no overlong
/// forms, surrogates or code points past U+10FFFF.
pub fn utf8_valid(data : Bytes) -> Bool {
  let n = data.length()
  let mut i = 0
  while i < n {
    let c = data[i].to_int()
    if c < 0x80 {
      i += 1
      continue
    }
    let mut lo = 0x80
    let mut hi = 0xbf
    let more = if c >= 0xc2 && c <= 0xdf {
      1
    } else if c == 0xe0 {
      lo = 0xa0
      2
    } else if c >= 0xe1 && c <= 0xec {
      2
    } else if c == 0xed {
      hi = 0x9f
      2
    } else if c >= 0xee && c <= 0xef {
      2
    } else if c == 0xf0 {
      lo = 0x90
      3
    } else if c >= 0xf1 && c <= 0xf3 {
      3
    } else if c == 0xf4 {
      hi = 0x8f
      3
    } else {
      return false
    }
    if n - i - 1 < more {
      return false
    }
    let second = data[i + 1].to_int()
    if second < lo || second > hi {
      return false
    }
    for k in 2..=more {
      let b = data[i + k].to_int()
      if b < 0x80 || b > 0xbf {
        return false
      }
    }
    i += more + 1
  }
  true
}

///|
/// Whether an answer's headers mark its outcome unknown: any
/// `x-wasmkeep-outcome` header (in any case) whose value is `unknown`. The
/// host sets it on an answer it made itself for a request that may have run,
/// and takes it from an actor's.
pub fn outcome_unknown(headers : Array[(String, String)]) -> Bool {
  headers.iter().any(fn(h) { h.0.to_lower() == "x-wasmkeep-outcome" && h.1 == "unknown" })
}

///|
/// A refusal's text: the body as UTF-8 (invalid bytes replaced), trimmed.
pub fn lossy(body : Bytes) -> String {
  @utf8.decode_lossy(body).trim(chars=" \t\n\r\u{0c}\u{0b}").to_string()
}

///|
/// Byte-wise order, as Rust sorts `Vec<u8>`.
pub fn compare_bytes(a : Bytes, b : Bytes) -> Int {
  let n = if a.length() < b.length() { a.length() } else { b.length() }
  for i in 0..<n {
    if a[i] != b[i] {
      return if a[i] < b[i] { -1 } else { 1 }
    }
  }
  a.length() - b.length()
}

///|
/// A decimal u64 (Rust's `u64::from_str`: digits, an optional leading
/// '+'); None if malformed or out of range.
pub fn parse_u64(s : String) -> UInt64? {
  let digits = if s.has_prefix("+") { s.view(start_offset=1) } else { s.view() }
  if digits.length() == 0 {
    return None
  }
  let max : UInt64 = 0xffff_ffff_ffff_ffff
  let mut v : UInt64 = 0
  for c in digits {
    if c < '0' || c > '9' {
      return None
    }
    let d = (c.to_int() - '0'.to_int()).to_uint64()
    if v > (max - d) / 10 {
      return None
    }
    v = v * 10 + d
  }
  Some(v)
}

// ---------------------------------------------------------------------- kv

///|
/// Keys are at most this long (bytes).
pub let max_key_len : Int = 1024

///|
/// A stored value.
pub(all) struct KvEntry {
  /// The bytes stored.
  value : Bytes
  /// Changes on every write of the key, and is never reused within a shard
  /// (not even after a delete), so a compare-and-set on an old version
  /// always loses.
  version : UInt64
  /// When the key expires (ms since the Unix epoch), or 0 if it does not.
  expires_at : UInt64
} derive(Eq, Debug)

///|
/// What a conditional write expects to find: anything, no key (or an
/// expired one), or a version.
pub(all) enum Expect {
  Any
  Absent
  Version(UInt64)
} derive(Eq, Debug)

///|
/// Whether a key at version `current` (None: absent) meets it.
pub fn Expect::allows(self : Expect, current : UInt64?) -> Bool {
  match (self, current) {
    (Any, _) => true
    (Absent, None) => true
    (Absent, Some(_)) => false
    (Version(v), Some(c)) => v == c
    (Version(_), None) => false
  }
}

///|
/// "any", "absent" or the version in decimal.
pub fn Expect::encode(self : Expect) -> String {
  match self {
    Any => "any"
    Absent => "absent"
    Version(v) => v.to_string()
  }
}

///|
/// The inverse; None if malformed.
pub fn Expect::decode(s : String) -> Expect? {
  match s {
    "any" => Some(Any)
    "absent" => Some(Absent)
    _ =>
      match parse_u64(s) {
        Some(v) => Some(Version(v))
        None => None
      }
  }
}

///|
/// The shard (0-based) that holds `key` when there are `shards` of them:
/// FNV-1a (64 bits) of the key's bytes, modulo the count (zero counts as
/// one). Part of the data layout: it never changes, and matches every other
/// SDK.
pub fn shard_for(key : Bytes, shards : UInt) -> UInt {
  let mut hash : UInt64 = 0xcbf2_9ce4_8422_2325
  for b in key {
    hash = hash ^ b.to_uint64()
    hash = hash * 0x0000_0100_0000_01b3
  }
  let n = if shards == 0 { 1UL } else { shards.to_uint64() }
  (hash % n).to_uint()
}

///|
pub fn encode_entry(e : KvEntry) -> Bytes {
  Writer::new().u64(e.version).u64(e.expires_at).bytes(e.value).finish()
}

///|
/// None if malformed or bytes are left over.
pub fn decode_entry(data : Bytes) -> KvEntry? {
  let r = Reader::new(data)
  guard r.u64() is Some(version) else { return None }
  guard r.u64() is Some(expires_at) else { return None }
  guard r.bytes() is Some(value) else { return None }
  guard r.is_empty() else { return None }
  Some({ value, version, expires_at })
}

///|
pub fn encode_keys(keys : Array[Bytes]) -> Bytes {
  let w = Writer::new().u64(keys.length().to_uint64())
  for k in keys {
    w.bytes(k) |> ignore
  }
  w.finish()
}

///|
/// A list's count, then that many items read by `item`; None if one is
/// malformed, the count promises more than the buffer holds (each item
/// takes at least `least` bytes) or bytes are left over.
fn[T] items(data : Bytes, least : Int, item : (Reader) -> T?) -> Array[T]? {
  let r = Reader::new(data)
  guard r.u64() is Some(n) else { return None }
  if n > (r.left() / least).to_uint64() {
    return None
  }
  let out = []
  for _ in 0..<n.to_int() {
    guard item(r) is Some(x) else { return None }
    out.push(x)
  }
  guard r.is_empty() else { return None }
  Some(out)
}

///|
pub fn decode_keys(data : Bytes) -> Array[Bytes]? {
  items(data, 4, fn(r) { r.bytes() })
}

///|
/// Sorts keys in byte order and keeps the first `limit`: the merge of every
/// shard's page.
pub fn merge_keys(keys : Array[Bytes], limit : UInt) -> Array[Bytes] {
  keys.sort_by(compare_bytes)
  let n = if keys.length().to_uint64() > limit.to_uint64() { limit.reinterpret_as_int() } else { keys.length() }
  keys[0:n].to_array()
}

// -------------------------------------------------------------- read cache

///|
/// The most entries an instance's read cache holds (absences included).
pub let read_cache_entries : Int = 4096

///|
/// The most bytes it holds: each entry counts its cache key (the class, one
/// byte, the key) plus its value. A larger value is not cached.
pub let read_cache_bytes : Int = 4 * 1024 * 1024

///|
priv struct Cached {
  at : UInt64
  entry : KvEntry?
}

///|
/// A bounded map of recent reads, keyed by bytes: at most `capacity` entries
/// and `budget` bytes. When an insert would pass either bound, expired
/// entries go first, then everything: simple, and a full cache is refilled
/// by the next reads.
pub struct ReadCache {
  priv capacity : Int
  priv budget : Int
  priv mut bytes : Int
  priv entries : Map[Bytes, Cached]
}

///|
pub fn ReadCache::new(capacity : Int, budget : Int) -> ReadCache {
  { capacity, budget, bytes: 0, entries: {} }
}

///|
/// Entries held.
pub fn ReadCache::size(self : ReadCache) -> Int {
  self.entries.length()
}

///|
/// The bytes they count against the budget.
pub fn ReadCache::used(self : ReadCache) -> Int {
  self.bytes
}

///|
fn cost(key : Bytes, entry : KvEntry?) -> Int {
  match entry {
    Some(e) => key.length() + e.value.length()
    None => key.length()
  }
}

///|
fn expired(c : Cached, now : UInt64) -> Bool {
  match c.entry {
    Some(e) => e.expires_at != 0 && e.expires_at <= now
    None => false
  }
}

///|
/// A hit read less than `max_age` ago: Some(entry), Some(None) for a cached
/// absence (or an entry that expired since); None on a miss.
pub fn ReadCache::get(self : ReadCache, key : Bytes, now : UInt64, max_age : UInt64) -> KvEntry?? {
  guard self.entries.get(key) is Some(hit) else { return None }
  let age = if now > hit.at { now - hit.at } else { 0 }
  if age >= max_age {
    return None
  }
  if expired(hit, now) {
    return Some(None)
  }
  Some(hit.entry)
}

///|
/// Remembers `entry` (None: the key is absent) as read at `now`. An entry
/// larger than the whole budget is not kept, and the key's older entry is
/// dropped.
pub fn ReadCache::insert(self : ReadCache, key : Bytes, now : UInt64, entry : KvEntry?) -> Unit {
  self.remove(key)
  let size = cost(key, entry)
  if size > self.budget {
    return
  }
  let full = fn() { self.entries.length() >= self.capacity || self.bytes + size > self.budget }
  if full() {
    let gone = []
    for k, v in self.entries {
      if expired(v, now) {
        gone.push(k)
      }
    }
    for k in gone {
      self.remove(k)
    }
    if full() {
      self.entries.clear()
      self.bytes = 0
    }
  }
  self.bytes += size
  self.entries.set(key, { at: now, entry })
}

///|
/// Forgets `key`.
pub fn ReadCache::remove(self : ReadCache, key : Bytes) -> Unit {
  if self.entries.get(key) is Some(v) {
    self.entries.remove(key)
    self.bytes -= cost(key, v.entry)
  }
}

// ------------------------------------------------------------------- queue

///|
/// A leased or delivered message.
pub(all) struct QueueMessage {
  /// Unique within the queue, never reused, the same on every delivery.
  id : UInt64
  /// Which delivery this is, from 1. Acks and retries name it, so one for
  /// an earlier lease of a message leased again is ignored.
  attempt : UInt
  /// When it was sent (ms since the Unix epoch).
  enqueued_at : UInt64
  /// What was sent.
  body : Bytes
} derive(Eq, Debug)

///|
/// What a consumer did with a message: `Ack` (handled: delete it), `Retry`
/// (deliver it again after the queue's backoff) or `RetryAfter(ms)`. A
/// retry of a message that had all its attempts dead-letters it.
pub(all) enum Outcome {
  Ack
  Retry
  RetryAfter(UInt64)
} derive(Eq, Debug)

///|
/// A lease (id, attempt) and its outcome.
pub(all) struct Settlement {
  id : UInt64
  attempt : UInt
  outcome : Outcome
} derive(Eq, Debug)

///|
/// A dead-lettered message.
pub(all) struct DeadLetter {
  /// The message as it was last delivered.
  message : QueueMessage
  /// When it was dead-lettered (ms since the Unix epoch).
  failed_at : UInt64
  /// Why: attempts exhausted, or the last delivery error.
  reason : String
  /// The body does not fit in a call, and `message.body` is empty in its
  /// place: do not send that one again. The queue has it still, and its own
  /// class reads it.
  body_omitted : Bool
} derive(Eq, Debug)

///|
let u32_max : UInt64 = 0xffff_ffff

///|
let u64_max : UInt64 = 0xffff_ffff_ffff_ffff

///|
fn read_message(r : Reader) -> QueueMessage? {
  guard r.u64() is Some(id) else { return None }
  guard r.u64() is Some(attempt) else { return None }
  guard r.u64() is Some(enqueued_at) else { return None }
  guard r.bytes() is Some(body) else { return None }
  // Rust's `u32::try_from` on the attempt.
  guard attempt <= u32_max else { return None }
  Some({ id, attempt: attempt.to_uint(), enqueued_at, body })
}

///|
fn write_message(w : Writer, m : QueueMessage) -> Unit {
  w.u64(m.id).u64(m.attempt.to_uint64()).u64(m.enqueued_at).bytes(m.body) |> ignore
}

///|
pub fn encode_messages(messages : Array[QueueMessage]) -> Bytes {
  let w = Writer::new().u64(messages.length().to_uint64())
  for m in messages {
    write_message(w, m)
  }
  w.finish()
}

///|
pub fn decode_messages(data : Bytes) -> Array[QueueMessage]? {
  items(data, 28, read_message)
}

///|
/// Kind 0 for an ack, 1 for a retry, with u64::MAX in the delay slot
/// meaning "the queue's backoff".
pub fn encode_settlements(settlements : Array[Settlement]) -> Bytes {
  let w = Writer::new().u64(settlements.length().to_uint64())
  for s in settlements {
    let (kind, delay) : (UInt64, UInt64) = match s.outcome {
      Ack => (0, 0)
      Retry => (1, u64_max)
      RetryAfter(ms) => (1, ms)
    }
    w.u64(s.id).u64(s.attempt.to_uint64()).u64(kind).u64(delay) |> ignore
  }
  w.finish()
}

///|
pub fn decode_settlements(data : Bytes) -> Array[Settlement]? {
  items(data, 32, fn(r) {
    guard r.u64() is Some(id) else { return None }
    guard r.u64() is Some(attempt) else { return None }
    guard r.u64() is Some(kind) else { return None }
    guard r.u64() is Some(delay) else { return None }
    guard attempt <= u32_max else { return None }
    let outcome = if kind == 0 {
      Ack
    } else if kind == 1 && delay == u64_max {
      Retry
    } else if kind == 1 {
      RetryAfter(delay)
    } else {
      return None
    }
    Some({ id, attempt: attempt.to_uint(), outcome })
  })
}

///|
pub fn encode_counts(counts : Array[UInt64]) -> Bytes {
  let w = Writer::new().u64(counts.length().to_uint64())
  for c in counts {
    w.u64(c) |> ignore
  }
  w.finish()
}

///|
pub fn decode_counts(data : Bytes) -> Array[UInt64]? {
  items(data, 8, fn(r) { r.u64() })
}

///|
pub fn encode_bodies(bodies : Array[Bytes]) -> Bytes {
  encode_keys(bodies)
}

///|
pub fn decode_bodies(data : Bytes) -> Array[Bytes]? {
  decode_keys(data)
}

///|
/// The dead letters of a listing, or of a `page`, which also says of each
/// whether its body was left out.
pub fn encode_dead(dead : Array[DeadLetter], page~ : Bool = false) -> Bytes {
  let w = Writer::new().u64(dead.length().to_uint64())
  for d in dead {
    write_message(w, d.message)
    w.u64(d.failed_at).bytes(@utf8.encode(d.reason)) |> ignore
    if page {
      w.u64(if d.body_omitted { 1 } else { 0 }) |> ignore
    }
  }
  w.finish()
}

///|
pub fn decode_dead(data : Bytes, page~ : Bool = false) -> Array[DeadLetter]? {
  items(data, 40, fn(r) {
    guard read_message(r) is Some(message) else { return None }
    guard r.u64() is Some(failed_at) else { return None }
    guard r.bytes() is Some(reason) else { return None }
    // Rust's `String::from_utf8`: invalid UTF-8 is malformed.
    guard utf8_valid(reason) else { return None }
    let reason = @utf8.decode_lossy(reason)
    let body_omitted = if page {
      match r.u64() {
        Some(0) => false
        Some(1) => true
        _ => return None
      }
    } else {
      // The listing of before has no place for it but the reason.
      message.body.length() == 0 && reason.has_prefix("too large: ")
    }
    Some({ message, failed_at, reason, body_omitted })
  })
}

// ---------------------------------------------------------------- workflow

///|
/// Where a workflow instance stands.
pub(all) enum WorkflowState {
  /// It has work to do now.
  Running
  /// For a sleep, a retry's backoff or events.
  Waiting
  /// The workflow returned; the status's output holds its output.
  Completed
  /// A step ran out of attempts, or the workflow failed; the status's
  /// error says why.
  Failed
  /// `cancel` stopped it.
  Cancelled
} derive(Eq, Debug)

///|
/// The state's name, as the workflow class writes it.
pub fn WorkflowState::name(self : WorkflowState) -> String {
  match self {
    Running => "running"
    Waiting => "waiting"
    Completed => "completed"
    Failed => "failed"
    Cancelled => "cancelled"
  }
}

///|
/// Whether the instance will run no further step.
pub fn WorkflowState::is_finished(self : WorkflowState) -> Bool {
  self is (Completed | Failed | Cancelled)
}

///|
/// An instance's status.
pub(all) struct WorkflowStatus {
  state : WorkflowState
  /// When waiting, until when at the latest (ms since the Unix epoch).
  wake_at : UInt64?
  /// When waiting for events, their names.
  waiting_for : Array[String]
  /// When completed, the workflow's output (which may be empty).
  output : Bytes?
  /// When failed, why.
  error : String?
  /// How many positions are recorded so far (steps, sleeps and waits).
  positions : UInt64
} derive(Eq, Debug)

///|
/// The Rust SDK's encode_status, byte for byte: the state, the wake time (0:
/// none), the event names joined with '\n', 1 or 0 for an output, the
/// output, the error (empty: none), the positions.
pub fn encode_status(s : WorkflowStatus) -> Bytes {
  let names = s.waiting_for.join("\n")
  Writer::new()
  .bytes(@utf8.encode(s.state.name()))
  .u64(s.wake_at.unwrap_or(0))
  .bytes(@utf8.encode(names))
  .u64(if s.output is Some(_) { 1 } else { 0 })
  .bytes(s.output.unwrap_or(b""))
  .bytes(@utf8.encode(s.error.unwrap_or("")))
  .u64(s.positions)
  .finish()
}

///|
/// What encode_status wrote. As in Rust, an unknown state or text that is
/// not UTF-8 is malformed; bytes after the positions are ignored.
pub fn decode_status(data : Bytes) -> WorkflowStatus? {
  let r = Reader::new(data)
  guard r.bytes() is Some(state) else { return None }
  guard r.u64() is Some(wake_at) else { return None }
  guard r.bytes() is Some(names) else { return None }
  guard r.u64() is Some(has_output) else { return None }
  guard r.bytes() is Some(output) else { return None }
  guard r.bytes() is Some(error) else { return None }
  guard r.u64() is Some(positions) else { return None }
  guard utf8_valid(state) && utf8_valid(names) && utf8_valid(error) else { return None }
  let state = match @utf8.decode_lossy(state) {
    "running" => Running
    "waiting" => Waiting
    "completed" => Completed
    "failed" => Failed
    "cancelled" => Cancelled
    _ => return None
  }
  let waiting_for = []
  for name in @utf8.decode_lossy(names).split("\n") {
    if name.length() > 0 {
      waiting_for.push(name.to_string())
    }
  }
  let error = @utf8.decode_lossy(error)
  Some({
    state,
    wake_at: if wake_at == 0 { None } else { Some(wake_at) },
    waiting_for,
    output: if has_output == 1 { Some(output) } else { None },
    error: if error.length() == 0 { None } else { Some(error) },
    positions,
  })
}
