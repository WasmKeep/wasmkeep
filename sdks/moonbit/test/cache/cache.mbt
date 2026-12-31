///|
pub let actor : @wasmkeep.Actor = @wasmkeep.Actor::new(init=run)

///|
fn run() -> Unit raise {
  let store = @wasmkeep.KvClient::new("slow", 1).with_read_cache(50)
  for key in ["get", "absent", "put", "delete"] {
    match key {
      "put" => store.put(key, b"A") |> ignore
      "delete" => store.delete(key) |> ignore
      _ => store.get(key) |> ignore
    }
    for i = 0; i < 2; i = i + 1 {
      guard store.get(key) is Some(e) && e.value == b"B" else { fail("stale") }
    }
  }
  guard store.get("large") is Some(e) && e.version == 1 &&
    e.value.length() == (16 << 20) - 16 && e.value[e.value.length() - 1] == b'z' else {
    fail("legacy value")
  }
  // helpers-0.27.0.txt, a case at a time from the fake host (sdks/test/delayed-kv.mjs).
  for ;; {
    let name = @utf8.decode_lossy(@wasmkeep.call("vectors/next").body)
    if name == "" {
      break
    }
    let said = one(name) catch {
      CallFailed(m) => "call|\{m}"
      Refused(_, m) => "refused|\{m}"
      Unknown => "unknown|\{@wasmkeep.ClientError::message(Unknown)}"
      Finished => "finished|\{@wasmkeep.ClientError::message(Finished)}"
      e => e.message()
    }
    @wasmkeep.call("vectors/said", verb="POST", body=@utf8.encode(said)) |> ignore
  }
  // A page of none would look like the end: the queue is not asked.
  for limit in [0, -1] {
    try jobs.dead_letters_after(0, 0, limit~) catch {
      Refused(400, "queue answered 400: a page of dead letters has a limit of at least 1") => ()
      _ => fail("another error")
    } noraise {
      _ => fail("a page of none")
    }
  }
}

///|
let jobs : @wasmkeep.QueueClient = @wasmkeep.QueueClient::new("queue/jobs")

///|
/// What a case reads, as the file writes it.
fn one(name : String) -> String raise @wasmkeep.ClientError {
  // client-error-vectors.txt: each is an error.
  if name.has_prefix("workflow") {
    let orders = @wasmkeep.WorkflowClient::new("orders")
    let _ = match name {
      "workflow-start" => orders.start("o1", b"")
      "workflow-cancel" => orders.cancel("o1")
      _ => orders.status("o1")
    }
    return "no error"
  }
  if name == "queue.dead-delete" {
    let ids : Array[UInt64] = [2, 9, 4]
    return jobs.delete_dead_letters(ids).map(fn(gone) { if gone { "1" } else { "0" } }).join(" ")
  }
  let dead = if name == "queue.dead" { jobs.dead_letters() } else { jobs.dead_letters_after(9, 2) }
  dead
  .map(fn(d) {
    let m = d.message
    let body = StringBuilder::new()
    for b in m.body {
      let hex = b.to_int().to_string(radix=16)
      body.write_string(if hex.length() < 2 { "0" + hex } else { hex })
    }
    let omitted = if d.body_omitted { "omitted" } else { "" }
    "\{m.id}/\{m.attempt}@\{m.enqueued_at}:\{body}\{omitted} \{d.failed_at} \{d.reason}"
  })
  .join(" ")
}
