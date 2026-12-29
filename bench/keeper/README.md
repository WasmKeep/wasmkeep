# keeper

The component of the kill test's cell of [apps that begin with this version](../kill/PLAN.md): numbered
writes, files, and the target of scheduled jobs. Every write, file and run carries a text, so that a scan of the
bucket shows what is in the clear. What it answers is at the head of [`src/lib.rs`](src/lib.rs).

It is a test tool and no example: [`examples/scheduled-job`](../../examples/scheduled-job) shows how a job is written.
