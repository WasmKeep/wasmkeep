// The behaviour script's routes (/sdk/...): what every SDK must answer
// alike. crates/wasmkeep-server/tests/languages.rs holds the answers; the
// guests of the other languages have the same routes.

///|
fn create_table() -> Unit raise {
  @wasmkeep.exec("CREATE TABLE IF NOT EXISTS t (k TEXT PRIMARY KEY, v)") |> ignore
}

///|
fn fired() -> Unit raise {
  @wasmkeep.exec("INSERT OR REPLACE INTO t VALUES ('fired', 1)") |> ignore
}

///|
fn why(sent : Result[Unit, @wasmkeep.SendError]) -> String {
  match sent {
    Ok(_) => "sent"
    Err(UnknownConnection) => "gone"
    Err(Backpressure) => "backpressure"
  }
}

///|
/// Sends to a client that does not read, until a send fails: /sdk/why says
/// why it did.
fn fill(conn : UInt64, _msg : @wasmkeep.Message) -> Unit raise {
  let frame = Bytes::make(65536, b'\x00')
  for _ in 0..<4096 {
    let sent = why(@wasmkeep.try_send(conn, Binary(frame)))
    if sent != "sent" {
      @wasmkeep.exec("INSERT OR REPLACE INTO t VALUES ('why', ?)", params=[@wasmkeep.text(sent)]) |> ignore
      return
    }
  }
}

///|
/// A failed statement's kind (what its message starts with), or `ran`.
fn kind(f : () -> Unit raise) -> String {
  try f() catch {
    Failure(m) => m.split(":").collect()[0].to_string()
    e => e.to_string()
  } noraise {
    _ => "ran"
  }
}

///|
/// `ran`, or the error as `kind: message`.
fn outcome(f : () -> Unit raise) -> String {
  try f() catch {
    Failure(m) => m
    e => e.to_string()
  } noraise {
    _ => "ran"
  }
}

///|
fn keep() -> Unit raise {
  @wasmkeep.exec("INSERT INTO t VALUES (hex(randomblob(8)), 'kept')") |> ignore
}

///|
/// A flush after a write, one inside a transaction, then a write that no
/// flush covers.
fn flush() -> String raise {
  keep()
  let flushed = outcome(fn() raise { @wasmkeep.flush() })
  @wasmkeep.exec("BEGIN") |> ignore
  let inside = outcome(fn() raise { @wasmkeep.flush() })
  @wasmkeep.exec("ROLLBACK") |> ignore
  keep()
  "\{flushed} | \{inside}"
}

///|
/// A durable delete inside a transaction, one outside, then a statement.
fn delete_durable() -> String raise {
  @wasmkeep.exec("BEGIN") |> ignore
  let inside = outcome(fn() raise { @wasmkeep.delete_self_durable() })
  @wasmkeep.exec("ROLLBACK") |> ignore
  let deleted = outcome(fn() raise { @wasmkeep.delete_self_durable() })
  let after = outcome(fn() raise { @wasmkeep.query("SELECT 1") |> ignore })
  "\{inside} | \{deleted} | \{after}"
}

///|
fn values() -> String raise {
  let said = "d\u{e9}j\u{e0} vu, plus long que vingt-trois octets"
  let r = @wasmkeep.query("SELECT ?, ?, ?, ?, ?", params=[
    @wasmkeep.null(),
    @wasmkeep.int(-9007199254740993L),
    @wasmkeep.real(1.5),
    @wasmkeep.text(said),
    @wasmkeep.blob(b"\x00\xff\x07"),
  ])
  let blob = r.get_blob(0, 4)
  "\{r.count()} \{r.columns.length()} \{r.is_null(0, 0)} \{r.get_int(0, 1)} \{r.get_real(0, 2)} \{r.get_text(0, 3)} \{blob.length()}:\{blob[1].to_int()}"
}

///|
fn tx() -> String raise {
  let count = "SELECT count(*) FROM t WHERE k = 'tx'"
  @wasmkeep.exec("BEGIN") |> ignore
  @wasmkeep.exec("INSERT INTO t VALUES ('tx', 1)") |> ignore
  @wasmkeep.exec("ROLLBACK") |> ignore
  let rolled_back = @wasmkeep.query_int(count)
  @wasmkeep.exec("BEGIN") |> ignore
  @wasmkeep.exec("INSERT INTO t VALUES ('tx', 1)") |> ignore
  let inside = kind(fn() raise { @wasmkeep.exec_durable("INSERT INTO t VALUES ('tx2', 1)") |> ignore })
  @wasmkeep.exec_durable("COMMIT") |> ignore
  "\{rolled_back} \{inside} \{@wasmkeep.query_int(count)}"
}

///|
fn int_text(sql : String) -> String {
  try @wasmkeep.query_int(sql) catch {
    _ => "error"
  } noraise {
    n => n.to_string()
  }
}

///|
fn value_of(store : @wasmkeep.KvClient, key : String) -> String raise {
  match store.get(key) {
    Some(e) => @utf8.decode_lossy(e.value)
    None => "none"
  }
}

///|
fn ttl() -> String raise {
  let store = @wasmkeep.KvClient::new("kv", 1)
  store.put("at-once", b"v", ttl_ms=0) |> ignore
  store.put("kept", b"v") |> ignore
  "\{value_of(store, "at-once")} \{value_of(store, "kept")}"
}

///|
fn said(f : () -> Unit raise @wasmkeep.ClientError) -> String {
  try f() catch {
    e => e.message()
  } noraise {
    _ => "ran"
  }
}

///|
fn texts() -> String raise {
  let store = @wasmkeep.KvClient::new("kv", 1)
  store.put("taken", b"v") |> ignore
  let taken = said(fn() raise @wasmkeep.ClientError { store.compare_and_set("taken", Absent, b"w") |> ignore })
  let long = said(fn() raise @wasmkeep.ClientError { store.get("k".repeat(1025)) |> ignore })
  let nowhere = said(fn() raise @wasmkeep.ClientError {
    @wasmkeep.KvClient::new("nowhere", 1).get("k") |> ignore
  })
  "\{taken} | \{long} | \{nowhere}"
}

///|
fn first_of(headers : Array[(String, String)]) -> String {
  for h in headers {
    if h.0 == "x-twice" {
      return h.1
    }
  }
  "none"
}

///|
/// The header x-twice of this request, of an actor's answer and of a
/// server's: each has it twice.
fn first(req : @wasmkeep.Request, url : String) -> String raise {
  let called = @wasmkeep.call("counter/other", path="/sdk/twice")
  let got = @wasmkeep.fetch_url(url)
  "\{req.header("x-twice").unwrap_or("none")} \{first_of(called.headers)} \{got.header("x-twice").unwrap_or("none")}"
}

///|
fn zero(url : String) -> String {
  try @wasmkeep.fetch_url(url, timeout_ms=0, limit=0) catch {
    e => "error: \{e}"
  } noraise {
    r => "\{r.status}:\{@utf8.decode_lossy(r.body)}"
  }
}

///|
fn many() -> String raise {
  let kilobyte = Bytes::make(1000, b'x')
  let mut sum = 0L
  for _ in 0..<2000 {
    sum += @wasmkeep.query_int("SELECT length(?)", params=[@wasmkeep.blob(kilobyte)])
  }
  sum.to_string()
}

///|
/// Answers `route` (the path after /sdk/); `url` is the query's.
fn script(req : @wasmkeep.Request, route : String, url : String) -> @wasmkeep.Response raise {
  let ok = @wasmkeep.reply(200, "ok")
  let answer = match route {
    "values" => values()
    "syntax" => kind(fn() raise { @wasmkeep.exec("NOT SQL") |> ignore })
    "durable" => {
      let n = @wasmkeep.exec_durable("INSERT INTO t VALUES ('durable', ?)", params=[@wasmkeep.int(1)])
      let began = kind(fn() raise { @wasmkeep.exec_durable("BEGIN") |> ignore }) == "ran"
      "\{n} \{if began { "began" } else { "refused" }}"
    }
    "tx" => tx()
    "int" => "\{int_text("SELECT 7")} \{int_text("NOT SQL")} \{int_text("SELECT 1 WHERE 0")}"
    "keep" => {
      keep()
      @wasmkeep.query_int("SELECT count(*) FROM t WHERE v = 'kept'").to_string()
    }
    "delete" => {
      @wasmkeep.delete_self()
      "deleted"
    }
    "flush" => flush()
    "delete-durable" => delete_durable()
    "who" => {
      let a = @wasmkeep.self_address()
      "\{a.tenant}/\{a.class}/\{a.name}"
    }
    // Another instance draws others: the host's. (`Rand::chacha8()` of the core
    // library has a fixed seed.)
    "random" => @random.get_random_u64().to_string()
    "env" => @wasmkeep.env("NOT_SET").unwrap_or("none")
    "many" => many()
    "alarm" => {
      @wasmkeep.set_alarm(@wasmkeep.now_ms() + 50)
      (@wasmkeep.get_alarm() is Some(_)).to_string()
    }
    "fired" => @wasmkeep.query_int("SELECT count(*) FROM t WHERE k = 'fired'").to_string()
    "fails" => {
      @wasmkeep.exec("INSERT INTO t VALUES ('sdk-test-secret', 1), ('sdk-test-secret', 2)") |> ignore
      "ran"
    }
    "ttl" => ttl()
    "texts" => texts()
    "gone" => why(@wasmkeep.try_send(999999, Text("x")))
    "why" => {
      let r = @wasmkeep.query("SELECT v FROM t WHERE k = 'why'")
      if r.count() > 0 { r.get_text(0, 0) } else { "nothing" }
    }
    "zero" => zero(url)
    "first" => first(req, url)
    "twice" => return ok.with_header("x-twice", "one").with_header("x-twice", "two")
    "type" => return ok.with_header("content-type", "a/b")
    "bad-header" =>
      return ok
        .with_header("x-good", "1")
        .with_header("bad name", "2")
        .with_header("x-bad", "a\nb")
        .with_header("x-after", "3")
    "echo" => {
      let kind = req.header("content-type").unwrap_or("none")
      return @wasmkeep.reply_bytes(201, kind, req.body()).with_header("x-method", req.method_)
    }
    _ => return @wasmkeep.reply(404, "no such route\n")
  }
  @wasmkeep.reply(200, answer)
}
