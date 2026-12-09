// The test actor of ../run.sh: fetch reads the body and answers 200 with
// its length, or 400 when the read failed.

///|
pub let actor : @wasmkeep.Actor = @wasmkeep.Actor::new(fetch~)

///|
fn fetch(req : @wasmkeep.Request) -> @wasmkeep.Response raise {
  let body = try req.body() catch {
    _ => return @wasmkeep.reply(400, "failed\n")
  }
  @wasmkeep.reply(200, "\{body.length()}\n")
}
