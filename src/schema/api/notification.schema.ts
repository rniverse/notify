import { t } from '@rniverse/utils/valibot';

/**
 * Text Postgres can store: no NUL (`text` and `jsonb` both refuse U+0000)
 * and no lone UTF-16 surrogate (`jsonb` refuses those too). A message that
 * fails this would pass validation, be sent, and then fail every write —
 * so it is rejected up front, before anything is sent.
 */
export function storable(value: string): boolean {
	return !value.includes('\u0000') && value.isWellFormed();
}

const STORABLE = 'must not contain NUL or unpaired surrogate characters';
const ONE_LINE = /^[^\r\n]*$/;

// Limits: Resend takes up to 50 recipients per email; 320 is the longest
// valid address; 998 is RFC 5322's line limit (a subject is one header line).
export const limits = {
	recipients: 50,
	address: 320,
	subject: 998,
	html: 1_000_000,
	id: 64,
	idempotencyKey: 255,
} as const;

const text = (max: number) =>
	t.pipe(t.string(), t.maxLength(max), t.check(storable, STORABLE));

const emailPayload = t.object({
	to: t.pipe(
		t.array(t.pipe(text(limits.address), t.email())),
		t.minLength(1, 'at least one recipient'),
		t.maxLength(limits.recipients, `at most ${limits.recipients} recipients`),
	),
	subject: t.pipe(
		text(limits.subject),
		t.minLength(1),
		t.regex(ONE_LINE, 'subject must be one line (no CR/LF)'),
	),
	html: t.pipe(text(limits.html), t.minLength(1)),
	// Omit to use config.resend.from. One line: it becomes a mail header.
	from: t.optional(
		t.pipe(
			text(limits.address),
			t.minLength(1),
			t.regex(ONE_LINE, 'from must be one line (no CR/LF)'),
		),
	),
});

/**
 * `expiresAt`: an RFC 3339 time (`2026-12-18T12:00:00Z`, an offset instead of
 * `Z` is fine). Past it the notification is never sent — it is failed
 * instead, whether that is on the first try or a retry hours later (a
 * password-reset link that is dead by then shouldn't arrive at all).
 */
const RFC3339 =
	/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})$/;
const expiresAt = t.optional(
	t.pipe(
		t.string(),
		t.regex(
			RFC3339,
			'expiresAt must be an RFC 3339 time, e.g. 2026-12-18T12:00:00Z',
		),
		t.check(
			(v) => Number.isFinite(Date.parse(v)),
			'expiresAt is not a valid time',
		),
	),
);

// Discriminated union on `channel` (spec §6) — one arm per channel. `sms`,
// `whatsapp`, etc. each get a new arm + a new provider wrapper later; nothing
// here changes shape for that.
const notification = t.variant('channel', [
	t.object({ channel: t.literal('email'), payload: emailPayload, expiresAt }),
]);

// Same shape plus `id` — the Kafka wire format (spec §8). Used by the
// consumer to reject a malformed/unrelated message on the topic outright
// rather than let it crash-loop the consumer (a shape that's invalid can
// never become valid on redelivery). `v` is the wire format's version: absent
// on messages from before it existed, 1 now. Unknown keys are dropped.
const notificationMessage = t.variant('channel', [
	t.object({
		v: t.optional(t.literal(1)),
		id: t.pipe(text(limits.id), t.minLength(1)),
		channel: t.literal('email'),
		payload: emailPayload,
		expiresAt,
	}),
]);

/** The optional `Idempotency-Key` request header (printable ASCII). */
const idempotencyKey = t.pipe(
	t.string(),
	t.minLength(1),
	t.maxLength(limits.idempotencyKey),
	t.regex(/^[\x21-\x7e]+$/, 'printable ASCII, no spaces'),
);

export type EmailPayload = t.InferOutput<typeof emailPayload>;
export type NotificationInput = t.InferOutput<typeof notification>;
export type NotificationMessage = t.InferOutput<typeof notificationMessage>;

export const schema$notification = {
	send: notification,
	message: notificationMessage,
	idempotencyKey,
};
