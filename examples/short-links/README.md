# Short links

Your own link shortener. You make a link with a token, visitors are redirected,
and you see the clicks of each day. A link can end by itself.

## Run it

You need [`wasmkeep`](../../docs/start/first-actor.md#1-install-and-verify) and
Node.js 22 or later. The token is for who makes links:

```bash
cd examples/short-links
(cd ../../sdks/typescript && npm ci) && npm ci
printf 'LINKS_TOKEN=%s\n' "$(openssl rand -hex 32)" > .env.local && chmod 600 .env.local
wasmkeep dev
```

Open <http://localhost:8080>. Or use curl:

```bash
auth="Authorization: Bearer $(sed -n 's/^LINKS_TOKEN=//p' .env.local)"
links=localhost:8080/api/links
curl $links -H "$auth" -d '{"url":"https://example.com/sale","slug":"spring","seconds":86400}'
curl -i localhost:8080/spring                  # 302, to https://example.com/sale
curl $links/spring -H "$auth"                  # the address, the end, the clicks of each day
curl -X DELETE $links/spring -H "$auth"
```

Without `slug` you get a random name of 7 characters. Without `seconds` the link
never ends.

## How it works

1. Each link is one actor, such as `link/spring`, with its own database.
2. A visit goes to that actor, which counts it and gives the address. A busy
   link does not slow down the others.
3. When a link ends, an alarm deletes the actor. The name is free again.
4. A visit to a name that nobody made leaves nothing behind.

## For production

- Set `LINKS_TOKEN` for the front as a
  [secret](../../docs/deploy/deploying.md#secrets-in-the-bucket).
- **A server that dies can lose the last clicks**, never a link. Clicks are
  [batched writes](../../docs/build/what-saved-means.md#batched-writes), so a
  visitor does not wait for them. Robots that open a link count too.
- There is no list of all links. If you want one, keep the names in one more
  actor when you make a link.
- An address can make 10 links at once, then one every 2 seconds, and visit 200
  at once, then 10 a second. Behind a proxy,
  [use a header](../../docs/reference/project-file.md#limitsname).
