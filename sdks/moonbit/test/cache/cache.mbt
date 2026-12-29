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
}
