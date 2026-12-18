# notify

Internal email notification service (Bun + Elysia). Sends email through
Resend, synchronously or through Kafka, and keeps every notification's state
in Postgres so nothing is lost when Kafka or the provider is down. The full
design is in [notify-spec.md](notify-spec.md).

## Running

```bash
cp .env.example .env      # fill in DATABASE_URL, RESEND_API_KEY, KAFKA_*
bun install
bun run db:main generate  # migrations are generated, not committed
bun run db:main migrate
bun run dev               # or: bun run start
```

The server listens on `PORT` (default **3001**). Every route is under `/api`.
There is no auth: the service is meant for the private network only.

## API

| Route | What it does |
|---|---|
| `POST /api/notification/send/sync` | Sends now. `200 { status: 'sent', id }`; a definite provider rejection → `502 NOTIFICATION_SEND_FAILED`; a timeout, 429 or 5xx → `202 { status: 'pending', id }` (see below). |
| `POST /api/notification/send/async` | Publishes to Kafka (or writes a pending row if Kafka is down or slow). `200 { status: 'accepted', id }`. |
| `GET /api/notification/status/:id` | `{ id, status, updated_at }` — `pending`, `sent` or `failed`. 404 until the id is known. |
| `GET /api/health/live`, `/ready`, `/details` | Health. |

Body of both send routes:

```json
{ "channel": "email", "payload": { "to": ["a@b.co"], "subject": "Hi", "html": "<p>Hi</p>", "from": "optional@sender" } }
```

Limits (422 otherwise): 1–50 recipients; subject 1–998 characters on one
line; `from` on one line; html up to 1,000,000 characters; no NUL or
unpaired surrogate characters anywhere (Postgres can't store them).

### Idempotency-Key

Both send routes take an optional `Idempotency-Key` header (1–255
printable ASCII characters). With it, the notification id is derived from
the key, so retrying a request — after a timeout, a 5xx, a lost response —
refers to the same notification and it is sent at most once. A replay of a
sent notification answers `sent` again; the same key with a different body
answers `409 IDEMPOTENCY_KEY_REUSED`. Without the header every request is a
new notification.

### Behaviour changes (hardening pass)

- **Sync send, unknown outcome → 202.** A timeout, 429, 5xx or network
  failure used to be a 502 and a `failed_notifications` row, although the
  provider may have delivered the email; a caller retrying then sent it
  twice. Now the notification stays `pending`, the retry sweep finishes it
  under the same id, and the caller gets `202 { status: 'pending', id }`.
- **Transient failures don't use attempts up.** Only a definite rejection
  (a 4xx) counts against `max_attempts`. Async notifications get
  `NOTIFICATION_MAX_ATTEMPTS` (default 5); sync ones get 1.
- **Never sent past 23 hours or past `expires_at`.** Checked before every
  send. Resend remembers an idempotency key for 24 hours.
- **Status answers three fields** for failed notifications too (it used to
  return the whole row, recipients and content included).
- **Config fails loudly:** a malformed or out-of-range number or duration
  stops boot instead of being clamped or replaced by the default.
- **Timestamps are `timestamptz`.** Existing databases need a migration
  (see below).

## Configuration

See [.env.example](.env.example); every variable is described there and in
notify-spec.md §15.

## Tests

Needs the local Postgres in `.env.test` (`notify_test`) and Kafka from
`docker-compose.yml` (`bun run docker:up`, host port 59094). Tests never call
the real Resend API: `tests/fake-resend.ts` starts an in-process stand-in
and points `RESEND_BASE_URL` at it.

```bash
bun run test               # regenerates migrations, resets the test DB, runs the suite
NODE_ENV=test bun test     # just the suite, once the test DB is set up
```

`.env.test` is git-ignored; it needs at least:

```
INSTANCE_NAME=notify-test
DATABASE_URL=postgres://tester:tester@localhost:5432/notify_test
RESEND_API_KEY=re_test
KAFKA_BOOTSTRAP_SERVERS=localhost:59094
KAFKA_NOTIFICATIONS_TOPIC_NAME=notifications
KAFKA_NOTIFICATIONS_CONSUMER_GROUP_ID=notify-test
LOG_LEVEL=silent
```

## Migrations

`src/db/migrations` is generated from `src/db/schema.ts` and not committed
(how migrations are kept is an open decision). The hardening pass changed
the schema: every timestamp column is now `timestamp with time zone`, and
`notifications` has a partial index on `updated_at` where `status =
'pending'`. A database created before it needs that migration. Drizzle's
generated `ALTER … SET DATA TYPE timestamp with time zone` reads the old
values in the session's TimeZone: values the app wrote are UTC, while
`defaultNow()` ones are in the database's local time — so on a database
whose TimeZone isn't UTC, review the old rows before converting.
