# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- Nodes and commands [prefer fast bucket connections](../deploy/buckets.md#connection-choice)
  and close idle ones that stay slow. Busy lanes never hold up a request.
  Set `WASMKEEP_BUCKET_PREFER_FAST=0`
  to turn this off (#1153).

- **A node can serve HTTPS itself**, for a server without a proxy in front:
  `serve --https-listen` with a certificate that you bring (`--tls-cert`,
  `--tls-key`). A renewed one is taken without a restart, and no connection
  closes for it. `--http-listen` sends clients on from plain HTTP and answers
  certbot's challenges. On this port the node tells the app the client's address,
  the host and the scheme itself, whatever the client says of them, and one
  client address may hold 256 connections. The end of a certificate is a metric,
  a line of `wasmkeep cluster status` and an alert. [The guide](../deploy/https.md),
  and [when a proxy is less work](../deploy/https.md#https-without-a-proxy).

### Changed

### Fixed

- The guide for [three nodes behind one DNS name with Caddy](../deploy/front-door.md#dns-round-robin-with-caddy)
  said that each node gets a certificate of its own. That can fail, at the first one or weeks later at the
  renewal. It says now what the three need: one shared place, the DNS challenge, or a certificate you bring.
