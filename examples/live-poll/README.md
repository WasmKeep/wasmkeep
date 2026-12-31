# Live poll

Ask a question, share the link, and watch the votes move. Each visitor has one
vote. The poll closes itself at its time.

## Run it

You need [`wasmkeep`](../../docs/start/first-actor.md#1-install-and-verify) and
Node.js 22 or later.

```bash
cd examples/live-poll
(cd ../../sdks/typescript && npm ci) && npm ci
wasmkeep dev
```

Open <http://localhost:8080>, make a poll, and open its address in two browsers.
Or use curl, with the `id` from the first answer:

```bash
polls=localhost:8080/api/polls
curl $polls -d '{"question":"Tea or coffee?","options":["Tea","Coffee"],"seconds":600}'
curl -c voter.txt $polls/ID                            # the poll, and your cookie
curl -b voter.txt $polls/ID/vote -d '{"option":1}'     # Coffee: answers count from 0
curl -b voter.txt $polls/ID/vote -d '{"option":0}'     # {"error":"you have voted","yours":1}
```

## How it works

1. Each poll is one actor with its own database. It takes one vote at a time.
2. The first visit sets a cookie with a random number. The database has one row
   for each cookie, so a second vote is refused.
3. A vote is saved, then every open page gets the new results over a WebSocket.
4. An alarm closes the poll and tells the pages. 30 days later it deletes the
   poll.

## For production

- **A cookie is not a person.** Somebody with two browsers, or who deletes the
  cookie, votes again. When it matters, let people sign in, and use their user
  name in place of the cookie in `src/front.ts`.
- Anybody can make a poll, and anybody with the link can vote. To change that,
  check a token in the front, as [short-links](../short-links) does.
- One poll takes 1,000 open pages. For more, see
  [Busy actors](../../docs/build/hot-actors.md#many-people-in-one-room).
- The limits in `wasmkeep.toml` count by address, and an office can share one.
  Behind a proxy, [use a header](../../docs/reference/project-file.md#limitsname).
