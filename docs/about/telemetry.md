# Usage ping

**WasmKeep sends no usage data.** A usage report exists, but it is off by
default, and it has no destination of its own: the project runs no collector.

To send the report to a collector of your own:

```bash
WASMKEEP_USAGE_PING_URL=https://collector.example.com/ping \
  wasmkeep serve --usage-ping --actor counter=counter.wasm
```

With `--usage-ping` alone, the node logs that it has no endpoint and sends
nothing. A [node file](../reference/node-file.md) with several apps or with
hostnames sends nothing either, and the log says so. If the project ever runs a collector, its
address will be built into the release and written here.

## What the report contains

One small JSON document, by HTTP POST, a minute after the node starts and then
once a day:

```json
{"schema":1,"version":"0.31.0","os":"linux","arch":"x86_64","cluster":true,"classes":"1-9","resident_actors":"10-99"}
```

| Field | Meaning |
| --- | --- |
| `schema` | Format version of this report |
| `version` | WasmKeep's version |
| `os`, `arch` | Operating system and CPU architecture |
| `cluster` | Whether the node runs in a cluster (`--node-id`) |
| `classes` | Number of actor classes, as a range: `0`, `1-9`, `10-99`, `100-999`, `1000-9999`, `10000+` |
| `resident_actors` | Number of actors in memory at that moment, as the same ranges |

It contains nothing else: no id for the node or the installation, no names of
hosts, tenants, classes or actors, no addresses, no request data and no
configuration. Whoever receives it sees the IP address of the connection, as any
web server does.

The node writes each report to its log (`sending the usage ping`) before it sends
it. A failure is logged at debug level and never affects serving.

[The code](../../crates/wasmkeep-cli/src/usage.rs) is short.
