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
  // helpers-0.27.0.txt, as the fake host answers it (sdks/test/delayed-kv.mjs).
  let jobs = @wasmkeep.QueueClient::new("queue/jobs")
  let ids : Array[UInt64] = [2, 9, 4]
  guard jobs.dead_letters_after(9, 2) is [d] && d.message.id == 4 && d.failed_at == 9 && d.reason == "attempts exhausted" else {
    fail("page")
  }
  older(fn() { jobs.dead_letters_after(9, 2) |> ignore })
  guard jobs.delete_dead_letters(ids) == [true, false, true] else { fail("delete") }
  older(fn() { jobs.delete_dead_letters(ids) |> ignore })
}

///|
fn older(call : () -> Unit raise @wasmkeep.ClientError) -> Unit raise {
  let old = "queue answered 404: the queue's class is built with an SDK before 0.27, which cannot do this: build it again and deploy it"
  try call() catch {
    Refused(404, said) if said == old => return
    _ => fail("another error")
  } noraise {
    _ => fail("no error")
  }
}
