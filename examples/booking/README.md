# Booking page

People book a room by the hour. Two people can ask for the same hour at the same
moment: the first gets it, the second is told "taken". Each booking has a
reminder, and a secret link that cancels it.

## Run it

You need [`wasmkeep`](../../docs/start/first-actor.md#1-install-and-verify) and
Node.js 22 or later.

```bash
cd examples/booking
(cd ../../sdks/typescript && npm ci) && npm ci
wasmkeep dev
```

Open <http://localhost:8080>. Or use the API:

```bash
at=localhost:8080/api/room-1/$(date -u -d tomorrow +%F)
curl -X POST $at/14 -d '{"name":"Ann","email":"ann@example.com"}'   # {"hour":14,"secret":"..."}
curl -X POST $at/14 -d '{"name":"Bob","email":"bob@example.com"}'   # {"error":"taken"}
curl $at                                                            # {"opens":9,"closes":17,"taken":[14]}
curl -X DELETE $at/14 -H "Authorization: Bearer SECRET"             # {"cancelled":true}
```

## How it works

1. Each room and day is one actor, such as `booking/room-1:2027-03-12`. It takes
   one request at a time, so nobody books between its look and its write.
2. The booking and its alarm are saved together, before the answer.
3. The alarm sends the reminder to your webhook, and tries again until it is
   taken or the hour begins.
4. The page sends an `Idempotency-Key`. If the answer is lost, the same request
   again gets the same booking, not "taken".

## The reminder

Put your webhook in `.env.local`, then `chmod 600 .env.local`:

```text
WEBHOOK_URL=https://example.com/hook
REMIND_HOURS=24
```

It gets a `POST` with `id`, `type`, `room`, `day`, `hour`, `name` and `email`. A
booking made later than `REMIND_HOURS` before sends it at once. **The webhook can
get a reminder twice**, for example when its answer is lost. The `id` is the
same, also in the `Idempotency-Key` header: skip one that you have seen. For a
webhook on your machine, run `wasmkeep dev --allow-outbound 127.0.0.1`.

## For production

- Set your rooms in `src/front.ts` and in the page, your hours in
  `src/booking.ts`. Hours are in UTC: change that for your time zone.
- Without `WEBHOOK_URL`, reminders only go to the log. Set it as a
  [secret](../../docs/deploy/deploying.md#secrets-in-the-bucket).
- Anybody can book. The limits in `wasmkeep.toml` count by address: behind a
  proxy, [use a header](../../docs/reference/project-file.md#limitsname).
