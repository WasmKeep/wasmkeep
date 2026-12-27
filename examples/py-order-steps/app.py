"""Order steps for workflow.wasm. A retry uses the same payment key."""

from wasmkeep import Actor, env, http, steps, storage


def charge(step):
    if step.signal != "event":
        return steps.fail("approval timed out")
    url = env.get("PROVIDER_URL")
    if not url:
        return steps.retry("set PROVIDER_URL")
    try:
        r = http.fetch(url, "POST", {"Idempotency-Key": step.key}, step.input, 5000, 4096)
    except http.FetchError:
        return steps.retry("payment unavailable")
    if r.status != 200 or r.truncated:
        return steps.retry("payment unavailable")
    storage.exec("INSERT INTO receipts VALUES (?, ?)", step.key, r.body)
    return steps.next(r.body, steps.Next("ship", r.body))


def order(step):
    if step.definition != "v1":
        return None
    if step.name == "reserve":
        return steps.sleep(b"reserved", steps.Next("approval", step.input), 100)
    if step.name == "approval":
        return steps.wait(b"", steps.Next("charge", step.input), "approved", 60000)
    if step.name == "charge":
        return charge(step)
    if step.name == "ship":
        return steps.done(b"shipped " + step.input)
    return None


class Orders(Actor):
    def init(self):
        steps.init_handler()
        storage.exec("CREATE TABLE IF NOT EXISTS receipts (key TEXT PRIMARY KEY, receipt BLOB NOT NULL)")

    def fetch(self, req):
        return steps.handle("orders", req, order)


WitWorld, IncomingHandler = Orders.exports()
