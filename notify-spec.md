# notify — Specification

This document reflects decisions made during design discussion — it is
kept in sync with the implementation as it's built (see the status note at
the end of §18), not a one-time snapshot. Items not yet decided are marked
**(open)** and collected again in §18 rather than silently guessed at.

## 1. Purpose

A central notification-sending service. Decouples "send an email" from the
services that need to — **`aham` is integrated**: its password-reset and
invite emails go through `POST /api/notification/send/sync` on this service
instead of calling Resend directly (see `aham`'s spec §2/§12) — behind a
queued, retried, audited pipeline. Channel today is email only; the design
leaves room for other channels later without being built for them now.

Internal-only. Not exposed outside the private network; callers are
services that know about it. No auth/guards for v1 — see §14, §16.

## 2. Tech stack

- **Runtime:** Bun for local dev; code stays Node-compatible (global rule —
  no `Bun.*`-only APIs without a portable fallback).
- **Framework:** Elysia, same as `aham`.
- **Database:** PostgreSQL, via Drizzle ORM + `@rniverse/connectors/postgres`
  (`PostgresConnector`) — same as `aham`.
- **Queue:** Kafka via `@rniverse/connectors/kafka` (`KafkaConnector`, built
  on `kafkajs`; runs against real Kafka or Redpanda — in use here against an
  Aiven-hosted Kafka cluster). The producer and consumer are declared in
  the connector's config and connected by it; notify only subscribes / runs
  the consumer (§8).
- **Email provider:** `resend`, wrapped behind an internal interface (not
  called directly from service code) so a second provider or a swap later
  touches one file. **Confirmed the only service that still talks to
  Resend** — `aham` no longer does (§1).
- **Shared libs:** `@rniverse/utils` — `log`, `ulid`, `retry`, `Result`,
  same as `aham`/`connectors`.
- **Shared libs (cross-service), `@rniverse/shared`:** a fifth workspace
  package, extracted mid-build once `aham` and `notify` were found
  hand-rolling the same thing verbatim — see the workspace root's
  `/Users/sage/git/rniverse/CLAUDE.md` (`## shared` section) for the full
  rationale, not the `shared` repo's own `CLAUDE.md` (that one's just the
  generic Bun-project boilerplate `bun init` writes, unrelated). Provides:
  - `createRegistry` — connection lifecycle (status/health/init/close),
    named HTTP clients, and Kafka producer/consumer setup, all declared as
    config and connected/subscribed by one `init()` call. Notify uses the
    connections + Kafka pieces (not the HTTP-client piece — nothing here
    calls another internal service over HTTP).
  - `createApp` / `listen` / `boot` / `registerShutdown` — the Elysia app
    shell (onError envelope, openapi docs, per-request context wrap) and
    graceful shutdown, including the exact `if (import.meta.main) { ... }`
    boot sequence, which was byte-identical between `notify` and `aham`
    before the extraction.
  - `createErrorEnum` / `reasonOf` — the `[key, message, status]` list →
    `AppError` class + sequential-code generator pattern, and the
    `error instanceof Error ? error.message : String(error)` helper.
  - The request-logging middleware (path-only, no querystring — a route
    carrying secrets in query params must never land in logs).
  Every accessor this package exposes (`connections()`, `http()`) is a
  getter, not a plain property, matching the `pg()`/`mail()`
  convention already used for shared instances everywhere in this codebase.
- **Validation:** valibot, same as `aham` (Elysia 1.4+ Standard Schema
  support).
- **Lint/format:** Biome — config copied verbatim from `aham`.

## 3. Core architecture decision: DB-backed fallback at every failure point

Every async notification is buffered through Kafka, but a Kafka outage or a
provider failure must never silently lose it. The rule: **the only place
that writes to Postgres *before* a Kafka publish is a publish failure
itself.** On the happy path (publish succeeds), nothing is written until
the consumer handles the message — so there is exactly one writer per
notification at every point in time, never two contending over the same
row.

This is why the consumer must **commit its Kafka offset after handling a
message regardless of outcome** (sent, or recorded as `pending` /
`failed_notifications`) — it's what makes the retry cron the sole owner of
every subsequent attempt. Without it, a message could still be sitting
un-acked in Kafka while the cron is simultaneously retrying the same row
from Postgres.

"Regardless of outcome" means every outcome the message itself decides:
sent, pending, failed, or rejected as poison — including data Postgres
refuses to store (SQLSTATE class 22/54), which fails identically on every
redelivery. The one exception is a genuine infrastructure error (Postgres
unreachable, a connection dropped): the handler throws, the offset is not
committed, and Kafka redelivers once the infrastructure is back — the
message hasn't been handled at all yet, so nothing else owns it.

**Idempotency** is anchored on one id, not on write ordering:
`notification_id` is generated once, in the API layer (ULID, same
convention as `aham`'s `users.id` etc.), before anything else happens. It
flows unchanged into the Kafka payload, into every Postgres upsert, and
into Resend's idempotency key on every send attempt (consumer *and* retry
cron). That last one is the actual backstop — even the crash-mid-handling
case (consumer sends, dies before the upsert, Kafka redelivers) can't
double-send an email, because Resend itself no-ops the second call under
the same idempotency key. The DB "check if already `sent` before sending"
step is a cheap first-line skip, not the thing preventing duplicates.

## 4. Naming conventions

Same as `aham/spec.md §4` — single word is the default and preferred form,
no vague 2-word verb-noun/noun-noun blends, `service$domain` /
`utils$domain` for public surfaces, `__name` for file-private detail,
camelCase locals, snake_case reserved for DB columns and JSON keys. Layer
split (api / service / util / db / connections / consumers / schema), not
nested by route — `tsconfig.json`'s path aliases already carry this shape
over from `aham`.

### Files (current tree, diverges from `aham`'s in a few places)

```
src/
  index.ts                    — app bootstrap via @rniverse/shared/bootstrap
                                 (createApp/listen/boot); attaches the consumer
                                 listeners before connections().init()
  config.ts                   — the ONLY file that reads process.env;
                                 owns the declarative kafka.producers/consumers
  connections/
    index.ts                  — @rniverse/shared/registry's createRegistry
                                 (postgres required, kafka optional — connected
                                 in the background); exports connections(),
                                 kafka, pg()/mail()
    postgres.connection.ts    — PostgresConnector instance
    kafka.connection.ts       — KafkaConnector with its producer / consumer
                                 declared in config, recover timer (§8)
    email.connection.ts       — Resend client instance (notify only, §2)
  consumers/                  — one file per named Kafka consumer
    notifications.consumer.ts — exports onEachMessage (poison-message guard + dispatch)
    index.ts                  — { subscribers, attach } — attach() adds each
                                 consumer's `connect` listener: subscribe + run;
                                 kept separate from connections/ specifically so
                                 connections/index.ts never has to import a
                                 domain-specific message handler (would be circular
                                 — the handler itself needs pg() from @connections)
  services/
    email.service.ts          — the only direct Resend call in this codebase
    notification/
      dispatch.ts              — channel → provider routing
      orchestrator.ts           — send(): the orchestration layer (§7)
      publish.ts                 — submit(): async Kafka publish + Postgres fallback (§8)
      index.ts                    — service$notification = { send, submit }
    index.ts                      — re-exports AppError (from enums), service$email, service$notification
  schema/
    types.ts                  — NotificationChannel/Input/Opts/Outcome (moved out of
                                 services/notification/ — repo convention: local
                                 domain types live under schema/, not per-service)
    api/notification.schema.ts — valibot request + Kafka wire-format schemas (§6)
  enums/
    errors.enum.ts             — built via @rniverse/shared/error's createErrorEnum;
                                  also exports BOOTSTRAP_ERRORS for createApp()
    lock.enum.ts                — advisory-lock keys (§7); defined, not yet consumed
  db/schema.ts                 — table defs (§5)
  api/{health.api,notification.api,index}.ts — `/api`-prefixed routes (§13)
  scripts/check-kafka.ts        — one-off connectivity + topic-existence check
```

Not present: a `middlewares/` directory (the log middleware is
`@rniverse/shared`'s now) and a `connection-status.enum.ts` (the
`CONNECTION_STATUS` state machine lives inside `@rniverse/shared/registry`).

## 5. Database schema

| Table | Columns | Notes |
|---|---|---|
| `notifications` | `id` (ULID, PK — the `notification_id`), `channel` (`'email'` for now, see §6), `payload` (json, shape depends on `channel` — see §6), `status` (`'pending' \| 'sent'`), `current_attempt` (int, default `0`), `max_attempts` (int, default `1`), `expires_at` (nullable timestamp — renamed from `send_before`, name now matches what it does), `created_at`, `updated_at` | Row exists here from the moment either (a) an async publish fails, (b) the consumer/cron first touches it, or (c) a sync send is attempted (§9). `expires_at` empty/null never expires the row on time — only `current_attempt` vs `max_attempts` applies. |
| `failed_notifications` | Same shape as `notifications`, plus `moved_at` | Terminal. A row is moved here (not copied) once `current_attempt >= max_attempts` or `expires_at` has passed, whichever trips first. |
| `failures` | `id` (PK), `notification_id` (simple index, not a FK — confirmed), `reason`, `attempt` (int), `created_at` | Append-only audit of every failed attempt, by consumer, cron, or sync send. This is what the nightly metrics cron reads — it is not the same thing as `failed_notifications`, which is current terminal state. |
| `config` | `id` (PK), `key` (string, **unique index**, not a unique constraint — deliberate), `value` (json), `context` (json, present but unused/ignored for now — meaning deferred), `created_at`, `updated_at` | Generic runtime-editable settings, e.g. the metrics-alert recipient list. |

IDs are ULIDs (`ulid.generate()` from `@rniverse/utils`), same as `aham`,
for the same reason: chronological sort order.

## 6. Notification channel & payload

`channel` is its own column, not buried inside `payload` — so it can be
indexed, filtered, and dispatched on directly (per-channel status queries,
per-channel provider routing, per-channel metrics grouping) without
decoding JSON first. `payload`'s internal shape varies *by* `channel`
(email: `to`, `subject`, `html`/`body`, `from?`; a future `sms`: `to`,
`body`; …) — validated in application code by a discriminated union keyed
on `channel` (valibot), not enforced at the DB level, consistent with how
`aham` keeps shape rules at the app boundary rather than in Postgres (e.g.
username lowercasing).

**One row = one channel = one send.** Sending the same logical event to
multiple channels (email *and* SMS for the same event) is the **caller's**
responsibility — call the send API once per channel, each getting its own
`notification_id`. Rejected the alternative (one call, `channels: [...]`,
fan out internally) because payload requirements differ enough per channel
that a shared object either becomes a superset-of-everything blob (losing
type safety — the same problem restated) or needs N child rows internally
anyway (re-deriving this design, just hidden); and a fan-out makes
`/api/notification/status/:id` and per-channel retry/attempt semantics
ambiguous — is the parent "sent" when all children succeed, or any? does a
failed SMS retry independently of a succeeded email?

This is what keeps `send()` (§7) genuinely generic: it takes
`{ channel, payload }` and dispatches internally to whichever provider
wrapper handles that channel. Adding `sms` later is a new arm in the
discriminated union plus a new provider wrapper — nothing upstream changes.

**Confirmed.** Discriminated union on `channel`: `{ channel: 'email',
payload: EmailPayload }`, later `{ channel: 'sms', payload: SMSPayload }`,
etc.

`EmailPayload`:

```ts
type EmailPayload = {
	to: string[];
	subject: string;
	html: string;
	from?: string; // optional — omit to use Resend's account default
};
```

`from` is optional and passed through as-given when present; when absent,
`config.resend.from`'s default is used — **decided and built**, see §15
(`no-reply@notifications.rniverse.com`, not Resend's sandbox sender). `aham`
had the same pattern before it stopped sending email directly (§1); it no
longer has a `config.resend` at all.

## 7. `email.send()` vs `notification.send()`

Two distinct layers, not one function called two ways:

- **`email.send(payload)`** (and later `sms.send()`, etc. — one per
  channel) is the pure, channel-specific provider call. No DB, no attempts,
  no bookkeeping. This is the *only* thing that actually talks to Resend.
- **`notification.send(notification, opts?)`** is the orchestration layer.
  It dispatches to the right channel-level `send` based on `channel`,
  wires `notification_id` through as the provider idempotency key, and
  carries the business logic:
  - **Existence check first:** look up `notification_id` — if already
    `status: 'sent'`, no-op. This is *not* the duplicate-prevention
    mechanism (§3's Resend idempotency key is), just a cheap indexed
    lookup that skips a redundant provider call on the routine case
    (Kafka redelivery, or a cron re-touching an already-handled row).
    Lives here, once, rather than duplicated in each caller.
  - On success, upsert `notifications` → `sent`.
  - On failure, apply the attempt/expiry check (§11) and either upsert
    back to `pending` or move the row to `failed_notifications`, plus
    write a `failures` audit row.
  - `opts.source: 'async' | 'sync' | 'cron'` — which path triggered this
    attempt; audit/observability metadata only, doesn't change the
    attempt/expiry logic (that's the point of sharing one function).
    `opts` is optional; an untagged/ad-hoc call (script, test, REPL)
    defaults `source` to `'manual'` — a distinct 4th value, not silently
    mislabeled as one of the three real paths.

  **Confirmed — multi-instance coordination via Postgres advisory lock,
  not per-row claiming:** if `notify` runs more than one instance, each
  firing its own retry/metrics cron on the same schedule, the existence
  check alone doesn't stop two instances racing on the same row
  simultaneously. Rather than an atomic per-row claim
  (`UPDATE ... WHERE status = 'pending' ... RETURNING`), each cron wraps
  its entire run in `pg_try_advisory_xact_lock(<job key>)`: whichever
  instance's connection acquires it runs the job for that tick; every
  other instance gets `false` back immediately and skips the tick
  entirely. Transaction-scoped (`_xact_`), not session-scoped — releases
  automatically when the job's transaction ends, including on a crash, so
  nothing can leave a stuck lock. Two distinct integer keys, one per cron
  (retry, metrics) — **not hardcoded magic numbers.** Same pattern as
  `aham`'s `enums/errors.enum.ts` (`enum$error`): a `list` of symbolic
  keys in `enums/lock.enum.ts`, values auto-generated sequentially via
  `sync$seq.next.seq()` at module load (raw bigints, not the zero-padded
  string form `sync$seq` uses for error codes — `pg_try_advisory_xact_lock`
  takes a real `bigint`):
  ```ts
  const list = [['RETRY_CRON', '...'], ['METRICS_CRON', '...']] as const;
  const next_key = sync$seq.next.seq();
  export const enum$lock = {
    keys: Object.fromEntries(list.map(([k]) => [k, next_key()])),
  };
  ```
  Call sites reference `enum$lock.keys.RETRY_CRON`, never a bare number.

  **Revised:** advisory locks are database-wide, so sequential keys (`1n`,
  `2n`) collide with any other app's first locks on the same database. Each
  key is now derived from its namespaced name — the first 8 bytes of
  `sha256("notify:<NAME>")` as a signed bigint (`lockKey()` in
  `enums/lock.enum.ts`) — still no magic numbers, and stable across deploys
  and reordering of the list.

  **No new connector work needed for this** — `@rniverse/connectors/postgres`'s
  `PostgresConnector.getInstance()` already returns a Drizzle instance whose
  `.transaction(async tx => { ... })` (postgres-js driver) pins the whole
  callback to one held connection, which is what an advisory lock
  requires — run the `pg_try_advisory_xact_lock` raw-SQL check and the
  job's own queries through the same `tx` inside that callback. This is
  application-level usage of the existing connector, not a change to it.

`notification.send()` is what the **consumer** (§8), the **retry cron**
(§11), and the **sync API** (§9) all call — the same function, which is
why "cron and consumer use the same logic" holds structurally, not just by
convention. The **metrics cron** (§12) calls `email.send()` directly,
bypassing `notification.send()` entirely — no DB bookkeeping, since a
report about the pipeline's own failures shouldn't loop back through it.

## 8. Send flow — async

`POST /api/notification/send/async` (§13):

1. **API layer:** generate `notification_id`. Attempt to publish
   `{ id, channel, payload }` to the `notifier` producer's configured topic
   (`config.kafka.producers.notifier.topic`, env `KAFKA_NOTIFICATIONS_TOPIC_NAME`
   — unkeyed, §10, §15). On publish failure only: insert a `notifications` row,
   `status: 'pending'`, `current_attempt: 0`. Respond
   `{ ok: true, data: { status: 'accepted', id } }` either way — this means
   "accepted into the pipeline," not "sent."
2. **Consumer**, on message receipt:
   - Look up `notifications` by id. If already `status: 'sent'`, no-op —
     commit the offset and move on (cheap skip; not the correctness
     mechanism, see §3).
   - Otherwise call `notification.send(notification, opts)` (§7) —
     `notification_id` goes through as the idempotency key.
     - **Success:** row is upserted `status: 'sent'` (inside
       `notification.send()` itself, not by the consumer).
     - **Failure:** attempt/expiry check (§11) applied inside
       `notification.send()` — increment `current_attempt`; either upsert
       back to `pending` (attempts remain and not expired) or move the row
       to `failed_notifications` (exhausted). Either branch also inserts a
       `failures` audit row with the reason.
   - **Commit the Kafka offset after handling, unconditionally** — this is
     the mechanism from §3, not optional (the one exception, an infra
     error, is spelled out there).
   - **The row is written before the provider is called**, not after:
     `notification.send()` first upserts the row as `pending` with the
     attempt counted, then dispatches. A notification Postgres can't store
     therefore fails before anything is sent, and is rejected as poison —
     not sent, then failed on the write, then redelivered and sent again.
   - An async notification gets `NOTIFICATION_MAX_ATTEMPTS` attempts
     (default 5) for definite provider rejections; transient outcomes don't
     use one up (§11).
   - The wire format carries `v: 1` (absent on older messages). Unknown keys
     are dropped, so a newer producer's extra fields don't break this
     consumer.

**Kafka never blocks boot or sync/status.** The registry lists the
`KafkaConnector` as `required: false`, and the registry connects an optional
connection in the background — a slow or unreachable broker never holds up
`connections().init()`, which also runs no health check.

**Recovery is the drivers' and the connector's, not notify's.** The producer
and consumer are declared in the `KafkaConnector`'s config
(`connections/kafka.connection.ts`); the connector connects them once it's
ready. `recover: { every }` (from `KAFKA_RECOVER_EVERY`, default `30s`)
re-checks the connector on a timer — connecting while it has none, else a
health check — so a broker that was down at boot or dropped mid-run is
noticed back without anything calling `/api/health`. kafkajs reconnects and
restarts a crashed consumer with its subscription; an open circuit tears
nothing down. The only thing notify adds is `consumers.attach()`: a
`connect` listener per consumer that subscribes (retrying a few times — a
topic can be briefly unknown to a broker that just started) and runs it,
once per new kafkajs consumer.

Step 1's publish uses the producer only when its state is `ready`; any other
state goes straight to the pending row, never waits on Kafka. The producer's
state follows the connector's down and back (kafkajs sends no producer event
on broker loss), so during an outage publish falls back immediately.
`/api/health` reports Kafka through the connector (a `CircuitOpenError` while
the breaker is open answers instantly).

Smoke-tested against local Docker (connectors' compose): broker unreachable at
boot — server up 3 ms after Postgres, async send falls back to a pending row;
broker down at boot then started — connector, producer and consumer connect
on their own, a published message is consumed; broker restarted mid-run —
kafkajs rides it out, message consumed; long outage mid-run — producer
`failed` within seconds, async send falls back in 40 ms, broker back →
everything `recovered` (the consumer through kafkajs's own restart, no
re-subscribe) and the next message is consumed; SIGINT — clean shutdown.

**Poison-message guard, before any of the above:** a message that isn't
valid JSON, or is valid JSON that doesn't match the notification shape
(`id`/`channel`/`payload`), can never become valid by being redelivered —
unlike a genuine infra error, retrying it forever just crash-loops the
consumer. Validated against `schema$notification.message` (the send schema
plus `id`) before dispatch; on failure, recorded directly into
`failed_notifications` (`max_attempts: 0` — "rejected before any attempt
was made", distinct from a row that tried and ran out of attempts) plus a
`failures` row with the parse/validation reason, `channel: 'unknown'` if
none could be read off the payload. The payload kept is the raw body as one
string (`{ raw, length, truncated }`, first 64 KiB), never the parsed value,
so nesting can't make the record itself fail; if Postgres still refuses it,
a record without the body is written, and the rejection never throws for
bad data. Only a 22/54 error from a write made *before* the dispatch counts
as poison; the same error after it is rethrown like an outage. The offset still commits — same
"never rethrow for something that can't self-resolve" principle as above.

## 9. Send flow — sync

`POST /api/notification/send/sync` (§13): generate `notification_id`, call
`notification.send(notification, opts)` (§7) immediately, inline, no Kafka
involved — same bookkeeping as §8's consumer path, just triggered directly
by the request instead of by a Kafka message. A sync send always gets
`max_attempts: 1`. A **transient** outcome — the provider timed out, answered
429 or 5xx, or the network failed — is not an answer: the email may even
have gone out. The row stays `pending` for the retry cron under the same id
and the caller gets **202** `{ ok: true, data: { status: 'pending', id } }`,
not a 502 that would invite a resend under a new id. With `max_attempts` defaulting
to `1`, a sync failure normally lands directly in `failed_notifications`,
not `pending`.

**Confirmed, revised from an earlier version of this section:** a *failed*
sync send **throws** `AppError('NOTIFICATION_SEND_FAILED')` (502), giving
`{ ok: false, error: { code, message } }` — not a 200 with a `status:
'failed'` body field. A sync caller wants a definite HTTP-level signal it
can branch on without inspecting a body field for the outcome, and 502
("upstream/dependency failed") is more honest than 200 for a request that
did not accomplish what it asked for. A *successful* sync send still
responds `{ ok: true, data: { status: 'sent', id } }`, since that's already
known before responding — genuinely unlike the async endpoint's generic
`accepted`.

## 10. Partitioning

No partition key. Confirmed: no ordering guarantee is required between any
two notifications, including two to the same recipient — so messages are
left unkeyed for maximum spread across consumers rather than keyed by
recipient.

## 11. Retry cron

Interval sourced from `NOTIFICATION_RETRY_EVERY` — a compact duration
string (`<integer><unit>`, unit one of `s m h d w y`; default `5m`), not a
bare minute count — var name and format are now decided, the interval
*value* is still a placeholder (§18).

Pulls `pending` rows from `notifications`. For each, applies the *same*
attempt/expiry logic as the consumer (§8) — one shared function, not
reimplemented twice, since it's the one place the "expired vs
attempts-exhausted" rule lives — and calls `notification.send()` (§7)
directly, bypassing Kafka entirely.
**How a sweep runs (revised):** it claims up to `NOTIFICATION_RETRY_BATCH`
(default 100) due rows (`pending`, not touched for a full interval by the
database's clock) in one short transaction — advisory lock, `SELECT … FOR
UPDATE SKIP LOCKED`, and `updated_at` set to the claim's time so no other
sweep takes them for an interval — and commits before sending anything.
Just before each send the row is taken again, only if it still carries that
claim (`UPDATE … WHERE updated_at = <claim>`): a batch that outlasts the
interval is shared with another instance's sweep, never sent twice. The
interval must exceed `RESEND_TIMEOUT_MS` (+1s), so a row being sent is never
due elsewhere. On stop, no further send starts and the claimed rows not yet
reached are released (due again at once); sends then happen outside any
transaction, one row at a time, `NOTIFICATION_RETRY_GAP_MS` apart (default
500 ms — Resend allows ~2 req/s). A 429 ends the sweep early. A row that
throws is logged and left for the next sweep; a row that can't be sent at
all (unknown channel, a payload that no longer validates) is moved to
`failed_notifications`.

**Transient vs definite failures:** a timeout, 429, 5xx, network failure, a
409 `concurrent_idempotent_requests` or a refused API key (401, 403
`invalid_api_key` — logged at error level) keeps the row `pending` without
using an attempt up (the attempt `claim` counted is given back). Only a definite rejection (any other 4xx) counts against
`max_attempts`. What bounds the transient case is the idempotency window:
Resend keeps an idempotency key for 24 h, so a row older than 23 h (or past
`expires_at`) is moved to `failed_notifications` before it is sent, never
sent again under a key Resend no longer remembers. Expiry is checked before
every send, not only after a failure.

Exactly one attempt per row per cron run — never loop attempts within a
single run. Success → `sent`. Failure → same branch as §8 (back to
`pending` with incremented attempt, or moved to `failed_notifications`),
with a `failures` audit row either way.

Because the consumer always commits its offset (§3), a row picked up here
was never going to be retried by Kafka redelivery too — the cron is the
sole retrier for anything past the first attempt.

## 12. Metrics cron

Runs nightly **(open — exact time/schedule)**. Reads the `failures` table,
grouped by `reason` and by quarter-of-day bucket **(open — bucket
boundaries and timezone, and the day-window definition: calendar day vs.
rolling 24h)**. Sends only if the count is non-zero. Recipients come from
`config` (key **open**, e.g. `metrics_admin_emails`). Confirmed: this email
is sent by calling `email.send()` (§7) **directly** — bypassing
`notification.send()` entirely, so no DB bookkeeping, no Kafka, no retry —
since it's a report about the pipeline's own failures, not traffic
through it.

## 13. API surface

| Route | Notes |
|---|---|
| `GET /api/health` | `connections().health()`'s raw report (`{ ok, isInWorkingState, services }`), no `{ ok, data }` envelope — identical to `aham`'s `/api/health`. |
| `POST /api/notification/send/async` | Kafka-buffered (§8). Response: `{ ok: true, data: { status: 'accepted', id } }`. |
| `POST /api/notification/send/sync` | Calls `notification.send()` inline, no Kafka (§9). Response: `{ ok: true, data: { status: 'sent', id } }` on success; a failure **throws** `AppError('NOTIFICATION_SEND_FAILED')` → 502, `{ ok: false, error: { code, message } }`. |
| `GET /api/notification/status/:id` | Looks up `id` in `notifications`, then `failed_notifications` — query both, whichever is efficient (implementation detail). **Confirmed:** a plain 404 for an id not (yet) in either table is fine, including during the brief async in-flight window before the consumer's first write — async callers are expected to know sending takes time and to wait/poll rather than treat an immediate 404 as authoritative. |

Every route lives under `/api` (`createAPI()` in `api/index.ts`,
`new Elysia({ prefix: '/api' })`) — **revised from an earlier version of
this section**, which had no prefix. Matches `aham`'s `/api` prefix;
`aham`'s `service$notify.send()` calls `/api/notification/send/sync`
accordingly.

**Idempotency-Key (added):** both send routes accept an optional
`Idempotency-Key` header (1–255 printable ASCII characters). The
notification id is then derived from it (`ik_` + 40 hex chars of its
SHA-256) instead of a fresh ULID, so a client retrying after a timeout or a
lost response names the same notification: a sent one answers `sent` again
without a second send, a pending one is retried under the same provider
key. The same key with a different body is refused with 409
`IDEMPOTENCY_KEY_REUSED`. The key's pending row is written before the
publish or the send, so this holds while the first request is still in
Kafka too, and `notification.send()` always dispatches the stored row's
payload, never the caller's. An async replay answers the notification's
state: `accepted` (pending), `sent` or `failed`.

**expiresAt (added):** both send routes take an optional `expiresAt` (RFC
3339). It becomes `expires_at` on the row (and travels in the Kafka message),
and past it the notification is failed instead of sent — checked before
every send, including the retry sweep's.

**Status (revised):** answers `{ id, status, updated_at }` whichever table
the row is in — never the payload (recipients, content).

**Input limits (added):** 1–50 recipients, each at most 320 characters;
subject 1–998 characters, one line; `from` one line, at most 320; html
1–1,000,000 characters; no NUL or unpaired surrogate anywhere (Postgres
can't store them). Anything else is a 422.

Response envelope otherwise reuses `aham`'s `{ ok: true, data }` /
`{ ok: false, error: { code, message } }` shape.

Note: `send/sync` and `send/async` nest a mode under the verb, which
doesn't have a precedent in `aham`'s flat `domain/entity/verb` convention
(§4) — a deliberate call for this service, not an oversight, just flagging
the divergence.

## 14. Auth

None. Internal-only, not exposed outside the private network — no guards,
no JWT verification, deliberately, for v1. See §16.

## 15. Config

Env vars needed, mirroring `aham`'s "one file (`config.ts`) reads
`process.env`, everything else takes it as an argument" rule:

- `PORT`, `NODE_ENV` — present.
- `INSTANCE_NAME` — **required.** The client name every connection reports
  (Postgres `application_name`, kafkajs `clientId`); `@rniverse/connectors`
  has no default.
- `DATABASE_URL` — present (points at a local `notify` DB). `.env.test`
  now exists, same pattern as `aham` (Bun auto-loads `.env.<NODE_ENV>` on
  top of `.env`): `DATABASE_URL` → `notify_test`, `LOG_LEVEL=silent`.
- `LOG_LEVEL` — present (`trace`).
- `NOTIFICATION_RETRY_EVERY` (duration string, default `5m` — renamed from
  the earlier bare-minutes `NOTIFICATION_RETRY_INTERVAL_MINUTES`, §11) and
  `NOTIFICATION_METRICS_CRON_HOUR` (sample: `0`, compiled into a cron
  expression `0 ${hour} * * *` for `config.jobs.metrics.cron`, §12) — env
  var names and formats are now decided; final values still open (§18).
- Kafka broker config — **done.** `KAFKA_BOOTSTRAP_SERVERS`,
  `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`,
  `KAFKA_SASL_PASSWORD`, `KAFKA_CA_CERTIFICATE` are translated into
  `KafkaConnector`'s config shape inside `config.ts` itself (`ssl`/`sasl`
  split from the protocol, mechanism lowercased, the CA cert's file
  contents read rather than its path forwarded) — verified end to end
  against the real Aiven-hosted broker (connect, topic metadata, produce,
  consume all confirmed working). `KAFKA_BOOTSTRAP_SERVERS` goes through as
  `brokers` unparsed — `KafkaConnector` splits the comma-separated string.
  `KAFKA_RECOVER_EVERY` (duration string, default `30s`) — the connector's
  `recover.every` (§8).
- **Producers/consumers are declared in `config.ts`, not hand-rolled in
  `connections/`** — `config.kafka.producers`/`config.kafka.consumers` are
  the single source of truth; `connections/kafka.connection.ts` creates one
  link per entry in the `KafkaConnector`'s config (`producers: [{ name }]`,
  `consumers: [{ name, groupId }]`); the connector connects them and
  `consumers.attach()` subscribes / runs each consumer (§8):
  ```ts
  // config.ts
  kafka: {
    producers: { notifier: { name, topic } },
    consumers: { notifications: { name, groupId, topic } },
  }
  ```
  Each entry is keyed by a stable TS property (`producers.notifier`,
  `consumers.notifications`) so call sites get a typo-checked reference —
  `config.kafka.producers.notifier` is a compile error if misspelled, unlike
  a string passed to `.find()`. The `name` field *inside* each entry is the
  link's name on the `KafkaConnector` (unique per connector, shown in log
  lines as `kafka/<name>`) — deliberately not the object key
  the entry is declared under, so the runtime/log label can differ per
  deployment (env-driven, `KAFKA_NOTIFICATIONS_PRODUCER_NAME` /
  `KAFKA_NOTIFICATIONS_CONSUMER_NAME`, each defaulting to its own object key)
  without a code change.
  - **One topic, shared:** `KAFKA_NOTIFICATIONS_TOPIC_NAME` (required) is
    both the `notifier` producer's topic and the `notifications` consumer's
    — notify publishes to itself (§8), so there is exactly one topic to
    configure, not two that must be kept equal by hand.
  - `notifier` producer: `KAFKA_NOTIFICATIONS_PRODUCER_NAME` (optional,
    default `notifier`).
  - `notifications` consumer: `KAFKA_NOTIFICATIONS_CONSUMER_GROUP_ID`
    (optional, default `notify-consumer`), `KAFKA_NOTIFICATIONS_CONSUMER_NAME`
    (optional, default `notifications`).
  - **Removed** — replaced entirely by the vars above: `KAFKA_TOPIC_NAME` /
    `KAFKA_GROUP_ID` (the original flat vars), and the intermediate
    `KAFKA_NOTIFIER_TOPIC_NAME` / `KAFKA_NOTIFIER_NAME` /
    `KAFKA_NOTIFICATIONS_NAME` / `KAFKA_NOTIFICATIONS_GROUP_ID`.
  - `consumers/index.ts`'s `subscribers` map is typed against `keyof typeof
    config.kafka.consumers` — a consumer declared in config without a
    handler wired up (or vice versa) is a compile error, not a silent
    runtime skip. Verified: deliberately breaking this mapping during
    development did produce a real `tsc` error, not just a claim.
- Numeric and duration settings fail boot when set to something malformed or
  out of range — never silently clamped or replaced by the default:
  `PORT`, `RESEND_TIMEOUT_MS` (1000–60000, default 10000),
  `NOTIFICATION_MAX_ATTEMPTS` (1–100, default 5, async only — §8, §9),
  `NOTIFICATION_RETRY_EVERY` (≥ `RESEND_TIMEOUT_MS` + 1s),
  `NOTIFICATION_RETRY_BATCH` (1–1000, default 100, §11),
  `NOTIFICATION_RETRY_GAP_MS` (0–60000, default 500, §11), `KAFKA_RECOVER_EVERY` (≥ 1s),
  `KAFKA_PUBLISH_TIMEOUT_MS` (100–60000, default 5000: how long an async
  request waits for the broker before falling back to the pending row),
  `NOTIFICATION_METRICS_CRON_HOUR` (0–23; read but nothing schedules it
  yet, §12).
- `RESEND_API_KEY` — present. `RESEND_FROM_EMAIL` — **done**, defaults to
  `no-reply@notifications.rniverse.com` (a real branded sender, not
  Resend's `onboarding@resend.dev` sandbox default `aham` used to use for
  the same setting before it stopped sending email directly, §1).
- `.env.example` — updated to mirror `.env`'s current structure, including
  the full producer/consumer Kafka var set above (previously a placeholder
  comment — now filled in).
- `AUTH_SERVICE_URL` — dropped from `.env`/`.env.example` (was leftover
  from copying `aham`'s file, vestigial per §14).

`connections/email.connection.ts`, `connections/postgres.connection.ts` and
`connections/kafka.connection.ts` all follow `aham`'s one-line-per-connector pattern — `config.ts` now
exists and both compile against it.

Plus the DB-backed `config` table (§5) for values that should be editable
without a redeploy (e.g. the metrics recipient list).

**`@rniverse/shared` dependency:** `"@rniverse/shared": "github:rniverse
/shared#dist"` in `package.json`, same git-dependency-on-a-built-branch
pattern as `@rniverse/utils`/`@rniverse/connectors`. Bumped via `bun update
@rniverse/shared` whenever the shared package's `dist` branch moves — no
lockfile auto-tracking, has to be done by hand on both `notify` and `aham`
after every shared publish (confirmed easy to forget one of the two;
happened once this build, caught by comparing `bun.lock` entries).

## 16. Deliberately deferred (not built, not in scope for this version)

- Auth / request guards on the send API (§14) — internal-network-only for
  now.
- Any channel beyond email (SMS, WhatsApp, Telegram, in-app, …) — the
  `channel` column (§6) means adding one later doesn't require a schema
  change, but none beyond email is implemented now.
- A templating/branding layer for email content — content is passed in as
  given, no shared layout system.
- Rate limiting.
- A second email provider — the `email.send()` boundary (§7) exists so this
  is a later, one-file change, not a rebuild.
- CORS — not applicable while nothing outside the private network calls
  this service.
- Multiple Postgres DBs or Kafka clusters — the current single-instance
  wiring in `connections/index.ts` (one `connections:` array, one `kafka:`
  block) is confirmed sufficient for more than one DB (just add more
  entries to the same array) without any `@rniverse/shared` change; a
  second Kafka *cluster* would need a second, independent
  `createRegistry({ kafka: { connector: cluster2, ... } })` call composed
  manually — also confirmed not to need a `shared` change, since
  `createRegistry` is a plain factory with no module-level state. Neither
  is needed today, so neither is built.

## 17. Tests

**Built.** Same shape as `aham`: integration tests through
`app.handle(new Request(...))` (no port bound), `import.meta.main` guarding
server startup, one app + connections per run (`tests/utils.ts` `getApp()`),
the DB truncated before each test (`tests/setup.ts`, preloaded by
`bunfig.toml`). Run with `bun run test`, not bare `bun test` — `pretest`
regenerates migrations and resets the test DB.

```
tests/app.test.ts                            — error envelope, x-request-id
tests/api/health.test.ts                     — /api/health with Postgres + Kafka up
tests/api/notification.sync.test.ts          — sent → 200; provider failure → 502 + failed row; 422s
tests/api/notification.async.test.ts         — publish → consume → sent; Kafka down → pending
                                               row at once; failed publish → pending row
tests/api/status.test.ts                     — 404 / from notifications / from failed_notifications
tests/services/orchestrator.test.ts          — already-sent skip, attempts, expiry, existing terms win
tests/consumers/notifications.consumer.test.ts — poison-message guard, called directly
```

**Infra — local, no live creds except Resend:**
- Postgres: the local server in `.env.test`'s `DATABASE_URL`
  (`notify_test`). `src/scripts/setup-test-db.ts` (`bun run db:test:setup`,
  run by `pretest` with `NODE_ENV=test`) creates it if missing, drops and
  re-migrates the schema — and refuses any database whose name doesn't end
  in `_test`.
- Kafka: `docker-compose.yml` — `apache/kafka:4.3.1`, KRaft, plain, host port
  `59094` (`bun run docker:up` / `docker:down`). `.env.test` points
  `KAFKA_BOOTSTRAP_SERVERS` there with `KAFKA_SECURITY_PROTOCOL=PLAINTEXT`,
  topic and group `notify-test`. Async tests wait for the consumer group to be
  `Stable` before publishing (a new group starts at the latest offset).
- Resend: **never the real API.** `tests/fake-resend.ts` (preloaded before
  anything creates the Resend client) starts an in-process stand-in for
  `POST /emails` on a free port and points `RESEND_BASE_URL` at it. It
  honours `Idempotency-Key` like Resend (a repeated key replays the first
  answer; a key still in flight gets 409 `concurrent_idempotent_requests`),
  rejects senders on `example.com` with 403 (the Resend SDK prints that
  error to the console — expected output), records every request (tests
  assert the header and count sends) and can be scripted (`fake.next(...)`:
  a delay, a 429, a 5xx). A pass-through spy on `service$email.send` also
  counts provider calls.

The list above predates the hardening pass, which added tests for: the
poison message (NUL) through `onEachMessage`, timeouts as unknown outcomes,
429/5xx retries, the same-id race, the retry sweep (pacing, 429 stop,
per-row errors, claiming outside a send, the advisory lock, a non-UTC
session), `Idempotency-Key`, input limits, the narrow status response,
config validation and the lock keys.

29 tests (at the time). Each rule below was checked by breaking it on purpose and seeing a
test fail: publish ignoring the producer state, expiry ignored, the
already-sent skip removed, a later call's attempt terms winning, the
empty-message guard.

## 18. Open decisions

1. **`config.context` (§5)** — deferred/ignored per your call, not
   blocking; may get a meaning or get dropped later.
2. **Final retry-cron interval / metrics-cron hour values** — env var names
   and formats are decided (§11, §15: `NOTIFICATION_RETRY_EVERY` duration
   string, `NOTIFICATION_METRICS_CRON_HOUR` integer); the sample values
   (`5m`, hour `0`) in `.env` are not necessarily final.
3. **Metrics-cron day-window/bucket details** (§12) — day-window
   definition (calendar day vs. rolling 24h), quarter-of-day bucket
   boundaries + timezone, and the `config` key name for the recipient
   list.

Item 4 (the old placeholder `KAFKA_TOPIC_NAME`) is resolved — replaced
entirely by the single shared `KAFKA_NOTIFICATIONS_TOPIC_NAME` (§15);
nothing left blocking there.

**Built and verified** — typechecks clean, boots, connects to Postgres and
Kafka, migration applied, and repeatedly smoke-tested as a real running
process against the actual Aiven-hosted broker + Resend (not just typed):
publish → subscribe → group-join → consume → dispatch → email actually
sent, a deliberately malformed message correctly rejected without
crash-looping the consumer, a deliberate sync-failure correctly producing
502, and a deliberate double-SIGINT confirming idempotent shutdown.

- `config.ts` — includes the declarative `kafka.producers`/`kafka
  .consumers` (§15).
- `db/schema.ts` + migration — `expires_at` (renamed from `send_before`,
  §5), `config`'s unique index, `failures`' plain index, all as specified.
- `connections/{postgres,email,kafka,index}.ts` — `index.ts` rebuilt on
  `@rniverse/shared/registry`'s `createRegistry`; `kafka` stays
  `required: false` in health (sync/status keep working if Kafka is down)
  and connected in the background by the registry (§8).
- `services/email.service.ts` — unchanged, still the only direct Resend
  call in this codebase.
- `services/notification/{dispatch,orchestrator,publish,index}.ts` — split
  out of what used to be one `notification.service.ts` file:
  `orchestrator.ts` owns `send()`'s bookkeeping, `publish.ts` owns the
  async publish + Postgres-fallback path, `dispatch.ts` is the
  channel→provider switch.
- `consumers/{notifications.consumer,index}.ts` — new directory (§4); the
  poison-message-safe handler (`GROUP_JOIN` logged so "hadn't joined yet"
  is visible instead of guessed, `reject()` records a malformed message
  into `failed_notifications`/`failures` instead of crash-looping the
  consumer) plus the barrel whose `attach()` subscribes + runs each consumer
  on its `connect` (§8).
- `schema/types.ts` — moved out of `services/notification/` (§4).
- `schema/api/notification.schema.ts` — unchanged, includes the Kafka
  wire-format schema used by the poison-message guard.
- `api/{health.api,notification.api,index}.ts` — `/api/health` plus the
  three notification routes (`send/sync`, `send/async`, `status/:id`), all
  under the `/api` prefix (§13); `send/sync` now throws on a failed attempt
  (§9) instead of returning `status: 'failed'` with 200.
- `enums/errors.enum.ts` — rebuilt on `@rniverse/shared/error`'s
  `createErrorEnum`; adds `NOTIFICATION_SEND_FAILED` (502, §9).
  `enums/lock.enum.ts` — unchanged, still defined, still not consumed (the
  crons that would use it aren't built).
- `index.ts` — rebuilt on `@rniverse/shared/bootstrap`'s `createApp`/
  `listen`/`boot`; `boot()` is the exact `if (import.meta.main) { ... }`
  body this file used to hand-roll, folded into `shared` once it was found
  byte-identical to `aham`'s.
- `drizzle.config.ts` — unchanged.
- **Removed, now `@rniverse/shared`'s:** `middlewares/log.middleware.ts`,
  the `connection-status.enum.ts` state machine, the
  `registerShutdown`/`listen` boot boilerplate. (The standalone Kafka
  producer/consumer factories went into `createRegistry` first, then out
  again: they're declared in the `KafkaConnector`'s config now, §8.)

**Not built yet:** the metrics cron (§12) — not blocked on anything (it
doesn't need Kafka, per §7/§12). The retry cron (§11) is built
(`jobs/retry.job.ts`, started only when run directly — `src/index.ts`).
