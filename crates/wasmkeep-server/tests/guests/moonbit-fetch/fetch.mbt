// A test guest for crates/wasmkeep-server/tests/fetch_langs.rs: the
// MoonBit SDK's fetch_url behind the same route as the Rust test-actor's.
//
// GET /fetch?url=U&send=N fetches U (percent-encoded) with a 5 s timeout
// and a 4096-byte limit: a GET, or a POST of N bytes of `x` when N > 0. It
// answers `STATUS:BODY`, or `error: ...`.
//
// /sdk/... is the behaviour script of every SDK (script.mbt).

///|
pub let actor : @wasmkeep.Actor = @wasmkeep.Actor::new(init=create_table, fetch~, alarm=fired, message=fill)

///|
fn hex_digit(c : Byte) -> Int? {
  let c = c.to_int()
  if c >= '0'.to_int() && c <= '9'.to_int() {
    Some(c - '0'.to_int())
  } else if c >= 'a'.to_int() && c <= 'f'.to_int() {
    Some(c - 'a'.to_int() + 10)
  } else if c >= 'A'.to_int() && c <= 'F'.to_int() {
    Some(c - 'A'.to_int() + 10)
  } else {
    None
  }
}

///|
/// The percent-decoded value of `name` in the query.
fn param(query : String, name : String) -> String? {
  for pair in query.split("&") {
    let parts = pair.split("=").collect()
    if parts.length() > 0 && parts[0] == name {
      let raw = @utf8.encode(if parts.length() > 1 { parts[1].to_string() } else { "" })
      let out = Buffer()
      let mut i = 0
      while i < raw.length() {
        if raw[i] == b'%' && i + 2 < raw.length() {
          match (hex_digit(raw[i + 1]), hex_digit(raw[i + 2])) {
            (Some(h), Some(l)) => {
              out.write_byte((h * 16 + l).to_byte())
              i += 3
              continue
            }
            _ => ()
          }
        }
        out.write_byte(if raw[i] == b'+' { b' ' } else { raw[i] })
        i += 1
      }
      return Some(@utf8.decode_lossy(out.to_bytes()))
    }
  }
  None
}

///|
fn fetch(req : @wasmkeep.Request) -> @wasmkeep.Response raise {
  let (path, query) = match req.path.find("?") {
    Some(q) => (req.path.view(end_offset=q).to_string(), req.path.view(start_offset=q + 1).to_string())
    None => (req.path, "")
  }
  if path.has_prefix("/sdk/") {
    return script(req, path.view(start_offset=5).to_string(), param(query, "url").unwrap_or(""))
  }
  if req.method_ != "GET" || path != "/fetch" {
    return @wasmkeep.reply(404, "GET /fetch?url=...\n")
  }
  let mut send = 0
  for c in param(query, "send").unwrap_or("0") {
    guard c >= '0' && c <= '9' else { break }
    send = send * 10 + (c.to_int() - '0'.to_int())
  }
  let url = param(query, "url").unwrap_or("")
  let answer = try {
    if send > 0 {
      @wasmkeep.fetch_url(url, verb="POST", body=Bytes::make(send, b'x'), timeout_ms=5000, limit=4096)
    } else {
      @wasmkeep.fetch_url(url, timeout_ms=5000, limit=4096)
    }
  } catch {
    Failure(m) => return @wasmkeep.reply(200, "error: \{m}")
    e => return @wasmkeep.reply(200, "error: \{e}")
  }
  @wasmkeep.reply(200, "\{answer.status}:\{@utf8.decode_lossy(answer.body)}")
}
