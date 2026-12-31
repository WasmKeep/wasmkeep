# Scheduled report, in Go

This [scheduled job](../../docs/build/scheduled-jobs.md) runs in a versioned app.
Finish any cluster upgrade before deploying it. Every live node must support jobs.
`wasmkeep dev` does not run schedules. For queue and key-value clients,
see the separate [jobs example](../jobs).

Build from this directory using the repository's [language toolchains](../../docs/build/languages.md):

```sh
./build.sh
```

For standard Go, `./build-std.sh` builds the same source as
`scheduled-job-std.wasm`; select that component in the project file.

The fixed demo app is `acme/scheduled-demo`. Only `acme/_jobs/nightly` may
`POST /daily`. Changing the configured tenant also works: the handler compares
the caller tenant with its own actor tenant. SQLite JSON functions validate the ordinary payload without a
new parser dependency. The report row is the effect: its `run_id`, planned time,
manual flag and exact reply commit together using durable `COMMIT`. A duplicate
returns that saved reply, even after restart. No external side effect is made.

The [shared vectors](../scheduled-job/conformance.json) and isolated scheduler
conformance test check the same behavior in every language. The example retains
all run IDs; choose a retention policy only after accounting for retries and
restore, as described in the guide.
