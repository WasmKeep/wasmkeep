# Typed clients and errors

Describe an actor's operations once, and call them as typed methods. Inputs and
answers are checked at run time too. This works in TypeScript and Rust, from an
actor or a front. A Rust actor and a TypeScript caller understand each other's
errors.

To call an actor from a browser, see [the React app](react.md).

## TypeScript

### 1. Write the contract

```ts
// cart-contract.ts
import { codec, defineContract, defineOperation, withQuery } from "@wasmkeep/sdk/contracts";

export const addItem = defineOperation({
  name: "cart.addItem",
  method: "POST",
  path: (input) => withQuery("/", { sku: input.sku }),
  input: codec.object({ sku: codec.string(), qty: codec.integer() }),
  output: codec.object({ count: codec.integer() }),
  errors: {
    "cart.out_of_stock": codec.object({ left: codec.integer() }),
    "cart.closed": codec.none(),
  },
});

export const getCart = defineOperation({
  name: "cart.get",
  path: "/",
  output: codec.object({ count: codec.integer(), note: codec.optional(codec.string()) }),
});

export const cart = defineContract({ addItem, getCart });
```

Import only `@wasmkeep/sdk/contracts` in this file. It then works in an actor, a
front, a test and an ordinary Node program.

`POST`, `PUT` and `PATCH` send the input as a JSON body. `GET`, `HEAD` and
`DELETE` send no body: put the input in the path, or give a `body` function.

### 2. Call the actor

```ts
import { actorClient } from "@wasmkeep/sdk"; // or "@wasmkeep/sdk/front"
import { addItem, cart } from "./cart-contract";

const client = actorClient();

const r = client.call("cart/alice", addItem, { sku: "A1", qty: 2 });
if (r.ok) {
  console.log(r.value.count);
}

// Or bind a whole contract to one actor:
const alice = client.bind("cart/alice", cart);
const same = alice.addItem({ sku: "A1", qty: 2 });
```

Calls are synchronous. In a test, `new Client(transport)` takes any object with
`call` and `callMany`.

### 3. Answer an error

```ts
import { problem } from "@wasmkeep/sdk/contracts";

fetch(req) {
  return problem(409, "cart.out_of_stock", "Out of stock", { left: 0 });
}
```

**The message and details are public.** Leave out stack traces, queries, storage
locations and credentials.

### Codecs

`string`, `number`, `integer`, `boolean`, `null`, `literal`, `oneOf`, `array`,
`record`, `object`, `optional`, `nullable`, `union`, `unknown` and `none`. Your
own validator works too, if it has `parse(input: unknown): T` and throws on a
bad input.

- `optional(c)`: the key may be absent, but not `null`. `nullable(c)`: the key
  must be there, and may be `null`.
- `object` drops the keys that it does not declare.
- `none()` is an empty body, or an error without details.

### Paths

Build paths with the `urlPath` template tag and queries with `withQuery`. They
encode each value, so a `/` in a value cannot change the path. A value that is
`.`, `..` or not valid text is refused before anything is sent. So is a path
with a `.` or `..` segment.

### Several calls at once

```ts
const [added, current] = client.batch([
  ["cart/alice", addItem, { sku: "A1", qty: 1 }],
  ["cart/bob", getCart],
] as const);
```

The calls start together. Each has its own result, in order, and one failure
does not hide the others. An invalid input is not sent; the others are. With
more than 16 calls, nothing is sent and each result is a `transport` failure.

## Rust

Enable the `client` feature of `wasmkeep-sdk`. It does not need the `actor`
feature, so a front can use it.

```rust
use wasmkeep_sdk::client::{Failure, Nullable, with_query};
use wasmkeep_sdk::{contract, record};

record! {
    pub struct AddItem { pub sku: String, pub qty: i64 }
}
record! {
    pub struct Count { pub count: i64, pub note: Option<Nullable<String>> }
}
record! {
    pub struct OutOfStock { pub left: i64 }
}

contract! {
    pub mod cart {
        fn add_item(AddItem) -> Count
            = POST |i: &AddItem| with_query("/", &[("sku", &i.sku)]),
            errors AddItemError {
                OutOfStock("cart.out_of_stock"): OutOfStock,
                Closed("cart.closed"),
            };
        fn get() -> Count = GET "/";
    }
}

let alice = cart::Client::new("cart/alice");
match alice.add_item(&AddItem { sku: "A1".into(), qty: 2 }) {
    Ok(reply) => println!("{}", reply.value.count),
    Err(Failure::Declared { error: cart::AddItemError::OutOfStock(o), .. }) => println!("{} left", o.left),
    Err(other) => println!("{}", other.kind()),
}
```

To answer an error:

```rust
use wasmkeep_sdk::problem::{self, Problem};

let p = Problem::new("cart.out_of_stock", "Out of stock")?.with_details(r#"{"left":0}"#)?;
let response = problem::response(409, &p)?;
```

The rules, limits and failure kinds are those of TypeScript. What differs:

- `Option<T>` is `optional`, `Nullable<T>` is `nullable`, `()` is `none()`.
  Integers go up to 2^53 - 1. There is no `union` and no `body` function.
- Build paths with `url_path!` and `with_query`. A path closure must name its
  type: `|i: &AddItem| ...`.
- For a batch: `alice.client().batch()`, `add` for each call, `send`, then
  `take(handle)` for each result.
- An error code that the operation does not declare is `Failure::Problem`.
- JSON answers have at most 64 keys in an object and 16 levels.
- In a test, use `Client::with_transport(transport, address)`.
- To read an error yourself, use `problem::classify` or `classify_response`
  (`classifyFailure` in TypeScript).

## What can go wrong

A call never throws for what the actor or the network does. It returns
`{ ok: true, status, value }` or `{ ok: false, failure }`. `failure.kind` is:

| Kind | Meaning |
| --- | --- |
| `transport` | No answer came. **The actor may have run, or not** |
| `declared` | An error of the contract: `code`, `message` and typed `details` |
| `problem` | An error with a code that the operation does not declare |
| `invalid-details` | A declared code, with details of the wrong shape |
| `unsupported-envelope` | An error in a version that this SDK does not read |
| `malformed-envelope` | It says that it is an error of this format, but is not valid |
| `http` | A plain failure: status and text, without this format |
| `invalid-response` | A success with a body that is too large, not JSON or the wrong shape |
| `invalid-request` | Your input is not valid. Nothing was sent |

For `transport`, `error.known` is `invalid-address`, `reentrant`, `too-large`,
`timeout` or `failed`, and `undefined` for a kind that this SDK does not know.

**The client never retries.** After a `transport` failure, a timeout or a 503,
the change may already be saved. The header `x-wasmkeep-outcome: unknown` says
so explicitly. Put an idempotency key in the input, and [save it with the
change](what-saved-means.md#make-retries-safe).

A typed call does not make a write durable. The handler does: use an
[`exec-durable` or a flush](what-saved-means.md) before it answers, and answer
an error if that fails.

A success body can have up to 1 MiB. Change it with `maxResponseBytes`
(`max_response_bytes` in Rust) on the operation.

## The error envelope

This is what `problem` writes. An answer is an envelope when its status is 400
or more and its content type is `application/vnd.wasmkeep.error+json`:

```json
{"v":1,"code":"cart.out_of_stock","message":"Out of stock","details":{"left":0}}
```

| Field | Rule |
| --- | --- |
| `code` | A letter, then letters, digits and `_ . : -`; at most 64 characters |
| `message` | At most 512 characters |
| `details` | Optional JSON: at most 8 levels, 64 keys in an object, finite numbers |
| Whole body | UTF-8, at most 16 KiB, 16 levels, no repeated key |

Writing one outside these limits throws a `RangeError` in TypeScript and gives a
`ProblemError` in Rust. Fields that a reader does not know are ignored.

An actor that does not use the envelope still works with a typed client. Its
failures are of kind `http`. An unhandled exception is still a plain 500.

## Change a contract later

During a deploy, callers and actors can be on different versions.

- **Safe:** a new output field, a new optional input field, a new error code (an
  older client sees it as `problem`).
- **Not safe:** a new required input field, another type, a required field that
  is gone. Add a new operation instead, and remove the old one when nobody calls
  it.
- To stop sending a field, first make it `optional` for all readers.
