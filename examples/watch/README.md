# Watch: an uptime monitor on WasmKeep

Two apps in one directory, which share nothing but the idea:

| | [The public page](#the-public-page) | [The private board](#the-private-board) |
| --- | --- | --- |
| For | a few sites, shown to everyone | many sites and servers, shown to you alone |
| Checks made by | the actors themselves | `watch-probe`, a small program on one or more machines |
| Checks | web | web, certificates, mail, SSH, TCP, DNS, ping |
| Actors | one per URL, and a hub | one |
| Page | open, live over WebSocket | behind a log-in |
| Needs | WasmKeep | WasmKeep, a timer (systemd), and a key for each probe |

To learn how actors work together, read the public page's code: one actor per
thing, each with its own alarm. The board is one actor for all, for a reason
that is [about cost](#why-one-actor).

## The public page

One actor per monitored URL, checking on its own
alarm, and one hub that keeps the list, delivers alerts to a webhook with
retries, and serves a live dashboard.

| Class | Actors | Role |
| --- | --- | --- |
| [`monitor`](monitor) | one per URL (`monitor/<id>`) | GET the URL every `every_s`, keep the last 1,000 checks, go down after two failures in a row and up after one success, tell the hub (an alert is kept with the change, numbered, and sent again until the hub takes it; the hub takes each number once), stream checks over WebSocket |
| [`hub`](hub) | one (`hub/main`) | create, update and delete monitors; record alerts durably and deliver them to the webhook with backoff; dashboard |

### Run it

From the repository root:

```bash
(cd examples/watch/monitor && cargo build --release --target wasm32-wasip2)
(cd examples/watch/hub && cargo build --release --target wasm32-wasip2)
cargo run -p wasmkeep-cli -- serve \
  --actor monitor=examples/watch/monitor/target/wasm32-wasip2/release/watch_monitor.wasm \
  --actor hub=examples/watch/hub/target/wasm32-wasip2/release/watch_hub.wasm \
  --access monitor=existing --access hub=existing:main
```

In another terminal:

```bash
H=localhost:8080/actor/hub/main
curl -X PUT $H/webhook -d 'https://hooks.slack.com/services/...'
curl -X PUT $H/monitors/site -d '{"url":"https://example.com","every_s":30}'
open http://localhost:8080/actor/hub/main/      # the dashboard
curl $H/monitors                                 # every monitor's status
curl $H/alerts                                   # alerts and their delivery
curl -X DELETE $H/monitors/site
```

Alerts are JSON with `text` and `content` fields, so Slack and Discord
incoming webhooks accept them as they are.

A check is a `GET` sent with `User-Agent: wasmkeep-watch/<version>`, and
any status below 400 counts as up. A site that answers a client it does
not know with an error (a 404, say) shows as down although browsers reach
it: allow that agent on the site, or monitor a path that answers everyone.

On a cluster, serve both classes on every node: a monitor whose node dies
keeps checking on another node.

### Configuration and access

Give the hub a token, and optionally the webhook, in a file only you can
read:

```bash
TOKEN=$(openssl rand -hex 32)
printf 'ADMIN_TOKEN=%s\nWEBHOOK_URL=https://hooks.slack.com/services/...\n' \
  "$TOKEN" > hub.env && chmod 600 hub.env
cargo run -p wasmkeep-cli -- serve --env hub=hub.env \
  --actor monitor=... --actor hub=... --access ...
```

In another terminal, with the same `TOKEN`:

```bash
H=localhost:8080/actor/hub/main
curl -X PUT $H/monitors/site -H "Authorization: Bearer $TOKEN" -d '...'
```

With `ADMIN_TOKEN` set, every change (`PUT`, `DELETE`) and `GET /webhook`
need `Authorization: Bearer <token>`; the dashboard and status reads stay
open. With `WEBHOOK_URL` set, `PUT /webhook` is refused. Monitors accept
changes only from the hub, so the token cannot be skipped by calling a
monitor directly. Without a token, anyone who can reach the hub can change
it: keep it on localhost or behind an authenticating proxy.

`--access monitor=existing` keeps outsiders from creating monitors: a
request for a monitor the hub did not create answers 404 and leaves
nothing behind. Without it, every new name requested would create an empty
monitor and its database.

`--access hub=existing:main` does the same for hubs, except that
`hub/main` itself may be created from outside (nothing else would create
it): any other `hub/<name>` answers 404.

### Alert delivery

A monitor keeps the alert for a state change in the same transaction as the
change, durable before the alert is sent, and sends what it keeps to the hub on
every alarm until the hub takes it: a failed call delays an alert, but does not
lose it. The hub takes each of a monitor's numbers once, and skips a report of
the state it recorded last.

The webhook gets each alert at least once. A crash after the receiver took it,
but before the hub recorded that durably, sends it again; so does an answer that
was lost. A receiver that must act once needs its own check.

### Known limits

- `GET /monitors` calls one monitor after another: fine for tens, slow for
  thousands.
- A monitor cannot set request headers of its own, or the statuses it accepts.

Tested end to end in `crates/wasmkeep-server/tests/watch.rs`.

## The private board

A list of checks in one file, a page that only you see, and one or more probes
that make the checks.

| Part | What it is |
| --- | --- |
| [`board`](board) | the actor `board/main`: the list, the state of each check, the history, the alerts and the page. It makes no check |
| [`probe`](probe) | `watch-probe`: each minute it asks the board what to do, does it, reports, and ends. It keeps nothing on disk |
| [`checks`](checks) | what both share: the list's format, whose turn a check is, and the signature of a request |

An actor cannot make these checks: it has no sockets, so no ping, mail or DNS,
and its outbound HTTP does not show a certificate's dates. So one program makes
all of them, in the same way.

### Try it on one machine

From `examples/watch`:

```bash
(cd board && cargo build --release --target wasm32-wasip2)
(cd probe && cargo build --release)
umask 077                                 # the files below are secrets
mkdir -p ~/watch && openssl rand -hex 32 > ~/watch/owner.key && openssl rand -hex 32 > ~/watch/probe.key
printf 'WATCH_KEY=%s\nPROBE_KEYS=home:%s\n' \
  "$(cat ~/watch/owner.key)" "$(cat ~/watch/probe.key)" > ~/watch/board.env
wasmkeep serve --project . --data-dir ~/watch/data --env board="$HOME/watch/board.env"
```

Write what to watch in `~/watch/checks.json`:

```json
{
  "checks": [
    { "id": "site", "name": "Site", "group": "Web", "kind": "http", "url": "https://example.com/" },
    { "id": "mail", "name": "Mail", "group": "Servers", "kind": "smtp",
      "host": "mail.example.com", "port": 465, "tls": "implicit" }
  ]
}
```

In another terminal, send it, then say what the probe may do in
`~/watch/probe.json`, and run a round:

```bash
H=http://localhost:8080/actor/board/main
printf 'Authorization: Bearer %s' "$(cat ~/watch/owner.key)" > ~/watch/header
curl -H @"$HOME/watch/header" -T ~/watch/checks.json $H/list
cat > ~/watch/probe.json <<'JSON'
{
  "watch": "http://127.0.0.1:8080/actor/board/main",
  "name": "home",
  "allow": { "kinds": ["http", "smtp"], "ports": [80, 443, 465] }
}
JSON
probe/target/release/watch-probe run ~/watch/probe.json ~/watch/probe.key
```

Open `http://localhost:8080/actor/board/main/` and sign in with the key in
`owner.key`. A new check is up after its first success.

### The list

One file, sent whole: a check that is not in it goes, with its history. A mistake
refuses the file, and says which check and which field. `GET /list` gives it
back. `watch-probe check FILE` reads one without sending it.

Every check has `id` (`[a-z0-9_-]`), `name` and `kind`. It may have:

| Field | Default | |
| --- | --- | --- |
| `group` | none | `"Web"`, or `"Clients / Web"` for a group in a group |
| `every_s` | 60; 300 for mail and SSH | a multiple of 60, and at least the default |
| `timeout_s` | 10 | at most 30, for the whole check |
| `retries` | 2 | failures in a row that are not yet "down" |
| `invert` | `false` | an answer is the failure |
| `cert_days` | 14 | warns this long before the certificate ends |
| `note` | none | for you |

| `kind` | Its fields | It is up when |
| --- | --- | --- |
| `http` | `url`, `method` (`GET`, `HEAD`), `accept` (`["200-299"]`), `redirects` (5), `contains`, `json` (`{"at": "/status", "equals": "pass"}`) | the last answer has an accepted status, and the text or the value |
| `tls` | `host`, `port` | the certificate is valid |
| `tcp` | `host`, `port` | the port accepts a connection |
| `smtp`, `imap`, `pop3` | `host`, `port`, `tls` (`implicit`, `starttls`, `none`) | the server greets, with a valid certificate |
| `ssh` | `host`, `port` | the server says its name |
| `ping` | `host` | the machine answers |
| `dns` | `ask` (a name), `record` (`A`), `servers` (one) | that server has such a record |
| `dns-serial` | `ask` (a zone), `servers` (2 to 8) | they all give the same serial number |

**Mail and SSH get few connections**, since their servers count those without a
log-in and may block who makes many: one in 5 minutes, and one check for each host
and port. That holds for the kinds `smtp`, `imap`, `pop3` and `ssh`, and for any
other on the ports 22, 25, 110, 143, 465, 587, 993 and 995. Two names of one machine
count as two hosts.

With `"redirects": 0`, a redirect is the answer itself: accept it with
`"accept": ["300-399"]`.

**From Uptime Kuma** (its table, read on its server; Kuma itself is not touched):

```bash
sqlite3 -readonly -json kuma.db 'SELECT * FROM monitor' > monitors.json
watch-probe import-kuma monitors.json checks.json
```

It prints what it left out or changed, by Kuma's number. `watch-probe once
checks.json --spread 120` makes each check once from where you are, without a
board, and prints how many are up. `--out FILE` keeps the results.

### When it is down

- With several probes, **they take turns**: a check is made once a minute by all
  of them together, not once by each. The probe that makes it starts it at the
  same second of the minute as the others would.
- **Down** needs two probes that see it, and more failures in a row than
  `retries`, all of them counted together. If only one probe has news, one is
  enough, and the alert says "Seen by one place only".
- A check that fails from one place only stays up, with a warning on the page.
- **Up again** needs a success, and fewer than two probes that still see it fail.
- A probe that says nothing for 4 minutes is silent. That is an alert, the others
  take its turns, and what it said last no longer counts. If all are silent, the
  page says "not known", never "up".
- What a probe may not or cannot do is "not made": it tells nothing of the target.
  If no probe can make a check, three times in a row, one alert says so.
- After Watch itself was away, one alert says for how long, and every probe has
  four minutes to report before it counts as silent.
- A certificate that ends soon is told once a day until it is renewed.

The history has a count for each hour (8 days) and each day (400 days): checks
made, and those made while it was down. Single results are not kept.

### Who gets in

There is no public mode and no setting for one. Every path answers 401 without a
key, and names nothing. If a key is missing or shorter than 32 characters, all of
them answer 503.

- **You**: `WATCH_KEY`, once on the log-in page. The cookie lasts 30 days
  (`HttpOnly`, `Secure`, `SameSite=Strict`), holds a signature and not the key,
  and only reads: to change the list, send the key itself in `Authorization:
  Bearer`. Signing out ends every session, on every device; so does a new
  `WATCH_KEY`. Make the key at random, as above: nothing counts wrong keys, since a
  lock would only let someone else shut you out.
- **A probe**: its own key in `PROBE_KEYS` (`north:KEY,south:KEY`). It signs each
  request (method, `Host`, path, time and body), the key is never sent, and it opens
  nothing but the probe's two paths. A proxy in between must keep `Host` as it is. A
  request is taken once, and a report only for the checks that this probe was given.

Use HTTPS for anything but this machine. Browsers keep a `Secure` cookie from
plain HTTP only for the machine itself: `http://localhost`, also through `ssh -L
8080:localhost:8080 server`, works in Chromium and Firefox. Safari was not tried.

**The list is in the actor's database, and in the bucket if you have one, in the
clear.** Whoever can read the server's disk, the bucket or a backup can read which
hosts you watch.

### What a probe may do

The list comes from the board, so whoever can change it could point the probes
anywhere. Each probe therefore has its own file, which wins:

| In the probe's file | |
| --- | --- |
| `watch` | the board: `https://watch.example.com/actor/board/main`. `http://` is for a board, a proxy or a tunnel on this machine only |
| `connect` | optional, `HOST:PORT` to connect to in its place: for a node that tells its apps apart by name |
| `name` | its name in `PROBE_KEYS` |
| `allow.kinds`, `allow.ports` | the only kinds and ports it uses, redirects included |
| `allow.allow_private` | `false`: private and loopback addresses are refused, also when a name or a redirect leads to one |
| `ca` | optional, a PEM file of more certificate authorities |

It is polite: one connection a check, `User-Agent: wasmkeep-watch/<version>` for
web, a greeting and a goodbye for mail and SSH, no log-in ever, no retry within a
round (ping sends up to three packets), and starts spread over 20 seconds.
It connects to a mail or SSH server only when that is due by its own clock too, so
its clock must be within ten seconds of the board's.
Servers that block unknown visitors may still need to let its address in.

It prints one line a round, without a name: `12 checks: 11 up, 1 down, 0 not made`.

### Run the probe on a server

With [the service and the timer](probe/systemd), on each machine:

```bash
sudo install -m 755 watch-probe /usr/local/bin/
sudo install -d -m 700 /etc/watch-probe
sudo install -m 600 config.json key /etc/watch-probe/
sudo install -m 644 systemd/watch-probe.{service,timer} /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now watch-probe.timer
journalctl -u watch-probe -f
```

It runs as a user without a home, without files and without capabilities. The key
file must be closed to others; the group may read it only if root owns it. The
clocks of the machines must agree: a request more than two minutes off is refused.

### Alerts

Without `WEBHOOK_URL` in the board's settings, alerts are on the page only. With
it, each goes to that address as JSON (`text` and `content`, as Slack and Discord
take it), those of ten seconds together in one message of at most 1,900 characters.
If the webhook is busy or away, Watch tries again later: at least once. If it
refuses the message (a 4xx), that message is given up, the page says so, and the
next alerts go on.

**The message counts and does not name**: "Watch: 3 down. Open Watch for the
names." A chat belongs to someone else. `ALERT_NAMES=yes` puts the names in.

Watch cannot tell you that Watch is down: have something elsewhere look at it
(`/_wasmkeep/ready`).

### Why one actor

WasmKeep's own guide says one actor per thing, and the public page does so. For
this many checks, on a cluster with a bucket, the numbers of
[what it costs](../../docs/deploy/cost.md) say otherwise. An actor that wakes once
a minute goes back to sleep in between (after 30 s): one write to the bucket for
its check, and at least two for waking up. For 100 checks a minute, in a month:

| | Writes to the bucket | At $5 a million |
| --- | --- | --- |
| One actor per check (computed) | 100 x 43,200 x 3 = 13 million | $65 |
| One board and 3 probes (measured for 5 minutes, on one node) | 7 a minute: 310,000 | $1.55 |

A report is one write whatever it holds, so the board can keep a count for each
check. The other four of the seven are the board going to sleep and waking, once a
minute. The idle cluster itself asks for more than all of this. On one server
without a bucket, none of it costs anything.

What it gives up: one actor does one thing at a time, and takes 300 checks at
most. A report of 300 takes it well under a second, and the slow part, waiting for
sites, is the probe's.

Tested in `crates/wasmkeep-server/tests/watch_board.rs` (the board on a node) and
`examples/watch/probe/tests` (every kind of check against servers of the test).
