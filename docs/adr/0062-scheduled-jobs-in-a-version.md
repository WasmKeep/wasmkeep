# 0062. Scheduled jobs in a version

Accepted, 2026-12-28. Stored form only. Publication stays off.

## Context

A time zone name can mean different dates on two nodes. Their installed
rules can differ. A rollback must also recover the rules of its own day.

## Decision

Use `wasmkeep-manifest 11` only for a version with jobs. Keep formats
1 to 10 byte for byte. Keep token 3 in `current`.

After the other lines, write one line per job in strict name order.

```text
job NAME CRON ZONE SHA256 CLASS ACTOR PATH RULES
```

Separate fields with one space. End each line with LF. Use standard
padded base64 for the cron text as written, the actor name and the rule
bytes. Text is UTF-8. Use the project file's names and request paths.
The class must belong to this version and have internal access.
A front cannot receive a job.

Store the complete TZif file, at most 128 KiB. For `UTC` store the four
bytes `UTC0`. Check the lowercase hex SHA-256 of those bytes and parse
the rules without consulting the node's files. The whole manifest still
fits in 1 MiB. All job fields count when comparing versions. A change
of rules alone makes a new version. An unchanged deploy keeps its id.

Backup and app copies carry each manifest whole. Prune keeps the rules
as long as it keeps that version. There is no separate object to collect.

## Rollout

[ADR 0043](0043-rolling-upgrades.md) requires a floor of at least 0.26
and the word `jobs` from every live node of the app. Only a node that
runs jobs may say it. This build never does.

This build can inspect and back up 11. It refuses to install it even
with every node stopped. It refuses a deploy over it, a rollback from
or to it, and a restore that would install or keep it. A node stops at
startup. A follower keeps its previous version, reports unready and
retries. A reader of 0.25 refuses the header itself.
