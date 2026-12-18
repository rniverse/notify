import { createHash } from 'node:crypto';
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

/**
 * The notification id for a request. Without an `Idempotency-Key` header, a
 * new ULID. With one, an id derived from the key, so a client retrying the
 * same request (after a timeout, a 5xx, a lost response) names the same
 * notification and it is sent at most once. `existing` is that notification
 * when it was submitted before — with the same body; a different body under
 * the same key is refused (409).
 */
async function identify(
	key: string | undefined,
	body: NotificationInput,
): Promise<{ id: string; existing?: Awaited<ReturnType<typeof find>> }> {
	if (key === undefined) return { id: ulid.generate() };
	if (!t.is(schema$notification.idempotencyKey, key)) {
		throw new AppError(enum$error.key.VALIDATION_FAILED);
	}
	const id = idFor(key);
	const existing = await find(id);
	if (
		existing &&
		(existing.channel !== body.channel ||
			canonical(existing.payload) !== canonical(body.payload))
	) {
		throw new AppError(enum$error.key.IDEMPOTENCY_KEY_REUSED);
	}
	return { id, existing };
}

export const notificationAPI = new Elysia({ prefix: '/notification' })
	.post(
		'/send/sync',
		async ({ body, headers, set }) => {
			const { id } = await identify(headers['idempotency-key'], body);
			// One attempt: a sync caller wants an answer now (spec §9). A
			// transient outcome (timeout, 429, 5xx) isn't an answer — the email
			// may even have gone out — so it stays pending for the sweep and the
			// caller gets 202, not a 502 inviting a resend under a new id.
			const result = await service$notification.send(
				{ id, channel: body.channel, payload: body.payload, maxAttempts: 1 },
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
			const { id, existing } = await identify(headers['idempotency-key'], body);
			// A replay of one already in the pipeline: nothing more to do.
			if (!existing) {
				await service$notification.submit({
					id,
					channel: body.channel,
					payload: body.payload,
				});
			}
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
