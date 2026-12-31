# Contact form

A form for any website. It works without JavaScript, stops simple robots, and
tells you of each message. You read and delete the messages on a page of your own.

## Run it

You need [`wasmkeep`](../../docs/start/first-actor.md#1-install-and-verify) and
Node.js 22 or later. The token opens the owner's page:

```bash
cd examples/contact-form
(cd ../../sdks/typescript && npm ci) && npm ci
printf 'OWNER_TOKEN=%s\n' "$(openssl rand -hex 32)" > .env.local && chmod 600 .env.local
wasmkeep dev
```

Open <http://localhost:8080>, send a message, then read it at
<http://localhost:8080/owner>. Or use curl:

```bash
curl -i localhost:8080/f/contact -d name=Ann -d email=ann@example.com -d message=Hello   # 303, to /thanks
token=$(sed -n 's/^OWNER_TOKEN=//p' .env.local)
curl localhost:8080/messages/contact -H "Authorization: Bearer $token"
curl -X DELETE localhost:8080/messages/contact/1 -H "Authorization: Bearer $token"
```

## How it works

1. The pages are files. The front checks what is sent, and the owner's token.
2. One actor, `form/contact`, keeps the messages. It saves each one with an
   alarm, then the visitor is thanked.
3. The alarm tells your webhook, and tries again for 3 days.
4. A robot that fills in the hidden field is thanked too, and nothing is kept.
   Each address can send 5 messages at once, then one every 6 minutes.

## The webhook

Add `WEBHOOK_URL=https://...` to `.env.local`. It gets a `POST` with `id`,
`form`, `name`, `email`, `message` and `text`, which a Slack webhook shows. **It
can get a message twice**, for example when its answer is lost. The `id` is the
same, also in the `Idempotency-Key` header: skip one that you have seen. Slack
does not, so it can show a message twice. For a webhook on your machine, run
`wasmkeep dev --allow-outbound 127.0.0.1`.

## For production

- Set `OWNER_TOKEN` for the front and `WEBHOOK_URL` for the class `form` as
  [secrets](../../docs/deploy/deploying.md#secrets-in-the-bucket). Without
  `WEBHOOK_URL`, nobody is told: you see the messages on the owner's page.
- For more forms, add their names to `FORMS` in `src/front.ts`. A form keeps 5,000
  messages, then refuses new ones until you delete some.
- The limit counts by address. Behind a proxy,
  [use a header](../../docs/reference/project-file.md#limitsname).
- Messages are personal data. Nothing deletes them for you.
