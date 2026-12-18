import { pg } from '@connections';
import { failed_notifications, failures, notifications } from '@db/schema';
import { and, eq, ne, sql } from '@rniverse/connectors/drizzle';
import { ulid } from '@rniverse/utils/id';
import { log } from '@rniverse/utils/logger';
import { t } from '@rniverse/utils/valibot';
import { schema$notification } from '@schema/api/notification.schema';
import type {
	NotificationInput,
	SendOpts,
	SendOutcome,
	SendSource,
} from '@schema/types';
import { asNotStorable } from '@utils/postgres';
import { scrub } from '@utils/text';
import { dispatch } from './dispatch';

/**
 * How long after a notification is created it may still be sent. Resend keeps
 * an idempotency key for 24 hours; a send after that under the same key could
 * deliver a second copy of an email whose first attempt timed out. An hour's
 * margin covers clock skew and a slow sweep.
 */
export const IDEMPOTENCY_WINDOW_MS = 23 * 60 * 60 * 1000;

type Row = typeof notifications.$inferSelect;

function isExpired(expiresAt: Date | null): boolean {
	return expiresAt !== null && expiresAt < new Date();
}

function pastWindow(createdAt: Date): boolean {
	return Date.now() - createdAt.getTime() > IDEMPOTENCY_WINDOW_MS;
}

/**
 * The writes `send` makes, one transaction each. Exported (as an object) so
 * tests can make one of them fail.
 */
export const store = {
	/**
	 * Record an attempt before it is made: insert the row as pending with
	 * attempt 1, or count one more attempt on the existing row. Returns the
	 * row, or `undefined` when it is already `sent` (never overwritten).
	 * Written first so that a notification Postgres can't store fails here,
	 * before anything was sent — not after, where every redelivery would
	 * send it again.
	 */
	async claim(
		notification: NotificationInput,
		terms: { max_attempts: number; expires_at: Date | null },
	): Promise<Row | undefined> {
		const { id, channel, payload } = notification;
		const [row] = await pg()
			.insert(notifications)
			.values({
				id,
				channel,
				payload,
				status: 'pending',
				current_attempt: 1,
				...terms,
			})
			.onConflictDoUpdate({
				target: notifications.id,
				set: {
					current_attempt: sql`${notifications.current_attempt} + 1`,
					updated_at: sql`now()`,
				},
				setWhere: ne(notifications.status, 'sent'),
			})
			.returning();
		return row;
	},

	/** Mark sent. An upsert, so it holds even if the row went missing meanwhile. */
	async sent(row: Row): Promise<void> {
		await pg()
			.insert(notifications)
			.values({ ...row, status: 'sent', updated_at: new Date() })
			.onConflictDoUpdate({
				target: notifications.id,
				set: { status: 'sent', updated_at: sql`now()` },
			});
	},

	/**
	 * Keep it pending for the sweep, with the failure audited in the same
	 * transaction. `refund`: the outcome was transient, so the attempt
	 * `claim` counted is given back (the audit row still names it). Returns false when the row turned out to be `sent` (a
	 * concurrent send under the same id won) — that is left alone.
	 */
	async retry(
		row: Row,
		failure: { reason: string; source: SendSource; refund?: boolean },
	): Promise<boolean> {
		return pg().transaction(async (tx) => {
			await tx.insert(failures).values({
				id: ulid.generate(),
				notification_id: row.id,
				reason: scrub(failure.reason),
				attempt: row.current_attempt,
				source: failure.source,
			});
			const updated = await tx
				.update(notifications)
				.set({
					status: 'pending',
					updated_at: sql`now()`,
					// A transient outcome: give back the attempt `claim` took.
					...(failure.refund
						? {
								current_attempt: sql`greatest(${notifications.current_attempt} - 1, 0)`,
							}
						: {}),
				})
				.where(
					and(eq(notifications.id, row.id), ne(notifications.status, 'sent')),
				)
				.returning({ id: notifications.id });
			return updated.length > 0;
		});
	},

	/**
	 * Move to failed_notifications (terminal), with the failure audited — one
	 * transaction. `row` is what to record when no notifications row exists.
	 * Returns false, changing nothing, when the row is `sent`.
	 */
	async fail(
		row: Row,
		failure: { reason: string; source: SendSource },
	): Promise<boolean> {
		return pg().transaction(async (tx) => {
			const [current] = await tx
				.select()
				.from(notifications)
				.where(eq(notifications.id, row.id))
				.for('update');
			if (current?.status === 'sent') return false;
			const moved = current ?? row;
			await tx.insert(failures).values({
				id: ulid.generate(),
				notification_id: row.id,
				reason: scrub(failure.reason),
				attempt: moved.current_attempt,
				source: failure.source,
			});
			await tx
				.insert(failed_notifications)
				.values({
					id: moved.id,
					channel: moved.channel,
					payload: moved.payload,
					status: 'failed',
					current_attempt: moved.current_attempt,
					max_attempts: moved.max_attempts,
					expires_at: moved.expires_at,
					created_at: moved.created_at,
					updated_at: new Date(),
				})
				// Two deliveries racing past the check in `send` both land here.
				.onConflictDoNothing({ target: failed_notifications.id });
			if (current) {
				await tx.delete(notifications).where(eq(notifications.id, row.id));
			}
			return true;
		});
	},
};

type Prepared = { outcome: SendOutcome } | { row: Row; outcome?: undefined };

/**
 * Everything before the dispatch: skip what is already sent or failed, fail
 * what is past its time, else claim (record the attempt). Every write here
 * happens before anything is sent, so one Postgres refuses for the data
 * itself can be reported as such (NotStorableError) by `send`.
 */
async function prepare(
	notification: NotificationInput,
	source: SendSource,
): Promise<Prepared> {
	const client = pg();
	const { id, channel, payload } = notification;

	const [existing] = await client
		.select()
		.from(notifications)
		.where(eq(notifications.id, id))
		.limit(1);

	// Cheap skip, not the correctness mechanism — that's the provider
	// idempotency key (spec §3).
	if (existing?.status === 'sent') {
		log.info({ id }, 'notification.send: already sent, skipping');
		return { outcome: { status: 'sent', id } };
	}

	// Already given up on: a redelivered message must not send it again.
	if (!existing) {
		const [failed] = await client
			.select({ id: failed_notifications.id })
			.from(failed_notifications)
			.where(eq(failed_notifications.id, id))
			.limit(1);
		if (failed) {
			log.info({ id }, 'notification.send: already failed, skipping');
			return { outcome: { status: 'failed', id } };
		}
	}

	const terms = {
		max_attempts: existing?.max_attempts ?? notification.maxAttempts ?? 1,
		expires_at: existing?.expires_at ?? notification.expiresAt ?? null,
	};

	// Checked before sending, not only after a failure: past its expiry, or
	// past the window its idempotency key protects it for, it must not go out.
	const createdAt = existing?.created_at ?? new Date();
	const stale = isExpired(terms.expires_at)
		? 'expired before it could be sent'
		: pastWindow(createdAt)
			? 'idempotency window passed before it could be sent'
			: undefined;
	if (stale) {
		const row: Row = existing ?? {
			id,
			channel,
			payload,
			status: 'pending',
			current_attempt: 0,
			...terms,
			created_at: createdAt,
			updated_at: createdAt,
		};
		if (!(await store.fail(row, { reason: stale, source }))) {
			return { outcome: { status: 'sent', id } };
		}
		log.error({ id, channel, reason: stale }, 'notification.send: not sent');
		return { outcome: { status: 'failed', id } };
	}

	const row = await store.claim(notification, terms);
	if (!row) {
		log.info({ id }, 'notification.send: sent meanwhile, skipping');
		return { outcome: { status: 'sent', id } };
	}
	return { row };
}

// Orchestration layer (spec §7) — the only thing consumer, retry cron, and
// the sync API call. Dispatches by channel, wires `id` through as the
// provider idempotency key, owns pending/sent/failed_notifications bookkeeping.
// Metrics cron bypasses this and calls service$email.send() directly.
//
// Throws NotStorableError when Postgres refuses the notification's data
// before anything was sent (a poison message for the consumer); any other
// error (Postgres down, ...) as it is.
export async function send(
	notification: NotificationInput,
	opts: SendOpts = {},
): Promise<SendOutcome> {
	const source = opts.source ?? 'manual';
	const { id, channel } = notification;
	log.info({ id, channel, source }, 'notification.send: start');

	let prepared: Prepared;
	try {
		prepared = await prepare(notification, source);
	} catch (error) {
		throw asNotStorable(error);
	}
	if (prepared.outcome) return prepared.outcome;
	const { row } = prepared;

	// What goes out is the stored row, not this call's input: under one id
	// (an Idempotency-Key) only the body stored first is ever sent.
	const stored = t.safeParse(schema$notification.send, {
		channel: row.channel,
		payload: row.payload,
	});
	if (!stored.success) {
		const reason = stored.issues.map((issue) => issue.message).join('; ');
		if (!(await store.fail(row, { reason: `unsendable: ${reason}`, source }))) {
			return { status: 'sent', id };
		}
		log.error({ id, reason }, 'notification.send: stored row unsendable');
		return { status: 'failed', id };
	}

	const dispatchStartedAt = Date.now();
	const result = await dispatch(
		stored.output.channel,
		stored.output.payload,
		id,
	);
	const dispatchMs = Date.now() - dispatchStartedAt;
	const attempt = row.current_attempt;

	if (result.ok) {
		await store.sent(row);
		log.info({ id, channel, attempt, dispatchMs }, 'notification.send: sent');
		return { status: 'sent', id };
	}

	const { reason, retryable, rateLimited, misconfigured } = result.error;
	// A transient outcome (timeout, 429, 5xx, network, a rejected API key)
	// uses no attempt up — `store.retry` gives the claimed one back: the
	// email may even have gone out. It stays pending until the idempotency
	// window ends. Only a definite rejection counts against max_attempts.
	const exhausted =
		!retryable && (attempt >= row.max_attempts || isExpired(row.expires_at));

	if (exhausted) {
		if (!(await store.fail(row, { reason, source }))) {
			return { status: 'sent', id };
		}
		log.error(
			{ id, channel, attempt, dispatchMs, reason },
			'notification.send: failed, exhausted — moved to failed_notifications',
		);
		return { status: 'failed', id };
	}

	if (!(await store.retry(row, { reason, source, refund: retryable }))) {
		return { status: 'sent', id };
	}
	const details = {
		id,
		channel,
		attempt,
		max_attempts: row.max_attempts,
		retryable,
		dispatchMs,
		reason,
	};
	if (misconfigured) {
		// Every send fails the same way until someone fixes the key.
		log.error(
			details,
			'notification.send: provider refused our API key — kept pending, fix RESEND_API_KEY',
		);
	} else {
		log.warn(details, 'notification.send: not sent, will retry');
	}
	return { status: 'pending', id, ...(rateLimited ? { rateLimited } : {}) };
}
