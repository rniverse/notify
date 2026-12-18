import { createHash } from 'node:crypto';
import { config } from '@config';
import { pg } from '@connections';
import { failed_notifications, notifications } from '@db/schema';
import { enum$error } from '@enums/errors.enum';
import { eq } from '@rniverse/connectors/drizzle';
import { Elysia } from '@rniverse/shared/elysia';
import { ulid } from '@rniverse/utils/id';
import { t } from '@rniverse/utils/valibot';
import {
	type NotificationInput,
	schema$notification,
} from '@schema/api/notification.schema';
import { AppError, service$notification } from '@services';
import { canonical, ok } from '@utils';

/** What the status route and a replay look at. */
async function find(id: string) {
	const client = pg();
	// Sequential, not parallel — a hit against `notifications` (the hot
	// table) is the common case, so this avoids a wasted second query on
	// the happy path (spec §13 leaves the choice open).
	const [current] = await client
		.select({
			id: notifications.id,
			status: notifications.status,
			updated_at: notifications.updated_at,
			channel: notifications.channel,
			payload: notifications.payload,
		})
		.from(notifications)
		.where(eq(notifications.id, id))
		.limit(1);
	if (current) return current;
	const [failure] = await client
		.select({
			id: failed_notifications.id,
			status: failed_notifications.status,
			updated_at: failed_notifications.updated_at,
			channel: failed_notifications.channel,
			payload: failed_notifications.payload,
		})
		.from(failed_notifications)
		.where(eq(failed_notifications.id, id))
		.limit(1);
	return failure;
}

/** The notification id an `Idempotency-Key` maps to. */
export function idFor(key: string): string {
	return `ik_${createHash('sha256').update(key).digest('hex').slice(0, 40)}`;
}

type Found = NonNullable<Awaited<ReturnType<typeof find>>>;

/** A different notification under the same key → 409. */
function same(existing: Found, body: NotificationInput): void {
	if (
		existing.channel !== body.channel ||
		canonical(existing.payload) !== canonical(body.payload)
	) {
		throw new AppError(enum$error.key.IDEMPOTENCY_KEY_REUSED);
	}
}

/**
 * The notification id for a request. Without an `Idempotency-Key` header, a
 * new ULID. With one, an id derived from the key, so a client retrying the
 * same request (after a timeout, a 5xx, a lost response) names the same
 * notification and it is sent at most once. The key is taken by writing the
 * pending row right away (`reserve`), before any publish or send, so a
 * second request under it always finds the first one's body — a different
 * body is refused (409), whatever stage the first one is at. `existing` is
 * set when the key was taken before (a replay).
 */
async function identify(
	key: string | undefined,
	body: NotificationInput,
	terms: { maxAttempts: number; expiresAt?: Date },
): Promise<{ id: string; existing?: Found }> {
	if (key === undefined) return { id: ulid.generate() };
	if (!t.is(schema$notification.idempotencyKey, key)) {
		throw new AppError(enum$error.key.VALIDATION_FAILED);
	}
	const id = idFor(key);
	const before = await find(id);
	if (before) {
		same(before, body);
		return { id, existing: before };
	}
	const reserved = await service$notification.reserve({
		id,
		channel: body.channel,
		payload: body.payload,
		...terms,
	});
	if (reserved) return { id };
	// Taken meanwhile by a concurrent request under the same key.
	const raced = await find(id);
	if (raced) same(raced, body);
	return { id, existing: raced };
}

/** `expiresAt` from the body, as a Date. */
const expiry = (body: NotificationInput) =>
	body.expiresAt === undefined ? undefined : new Date(body.expiresAt);

export const notificationAPI = new Elysia({ prefix: '/notification' })
	.post(
		'/send/sync',
		async ({ body, headers, set }) => {
			const expiresAt = expiry(body);
			// One attempt: a sync caller wants an answer now (spec §9).
			const { id } = await identify(headers['idempotency-key'], body, {
				maxAttempts: 1,
				expiresAt,
			});
			// A transient outcome (timeout, 429, 5xx) isn't an answer — the email
			// may even have gone out — so it stays pending for the sweep and the
			// caller gets 202, not a 502 inviting a resend under a new id.
			// `expiresAt` bounds how late the sweep may still send it.
			const result = await service$notification.send(
				{
					id,
					channel: body.channel,
					payload: body.payload,
					maxAttempts: 1,
					...(expiresAt ? { expiresAt } : {}),
				},
				{ source: 'sync' },
			);
			if (result.status === 'failed') {
				throw new AppError(enum$error.key.NOTIFICATION_SEND_FAILED);
			}
			if (result.status === 'pending') set.status = 202;
			return ok({ status: result.status, id });
		},
		{ body: schema$notification.send },
	)
	.post(
		'/send/async',
		async ({ body, headers }) => {
			const expiresAt = expiry(body);
			const { id, existing } = await identify(
				headers['idempotency-key'],
				body,
				{ maxAttempts: config.notification.maxAttempts, expiresAt },
			);
			// A replay of one already taken: nothing more to do but say where
			// it is — `accepted` while it is still on its way, else `sent` or
			// `failed`.
			if (existing) {
				const status =
					existing.status === 'sent' || existing.status === 'failed'
						? existing.status
						: 'accepted';
				return ok({ status, id });
			}
			await service$notification.submit({
				id,
				channel: body.channel,
				payload: body.payload,
				...(expiresAt ? { expiresAt } : {}),
			});
			return ok({ status: 'accepted', id });
		},
		{ body: schema$notification.send },
	)
	.get('/status/:id', async ({ params }) => {
		const found = await find(params.id);
		// The same three fields whichever table it's in — never the payload
		// (recipients, content).
		if (found) {
			const { id, status, updated_at } = found;
			return ok({ id, status, updated_at });
		}
		// Plain 404 for an id not (yet) visible in either table — confirmed
		// fine, async callers are expected to wait/poll (spec §13).
		throw new AppError(enum$error.key.NOT_FOUND);
	});
