import { config } from '@config';
import { pg } from '@connections';
import { failed_notifications, failures } from '@db/schema';
import type { EachMessagePayload } from '@rniverse/connectors/kafka';
import { ulid } from '@rniverse/utils/id';
import { log } from '@rniverse/utils/logger';
import { t } from '@rniverse/utils/valibot';
import {
	limits,
	schema$notification,
	storable,
} from '@schema/api/notification.schema';
import { describe } from '@services/email.service';
import { send } from '@services/notification/orchestrator';
import { scrub, scrubJSON } from '@utils/text';

/**
 * SQLSTATE classes that the same input fails with every time: 22 (data
 * exception — e.g. a NUL in jsonb, invalid text) and 54 (program limit
 * exceeded — e.g. a value too large). Redelivering such a message can only
 * fail again, so it is a poison message, not an outage.
 */
const DETERMINISTIC = ['22', '54'];

type PgError = { code: string; message: string };

/**
 * The Postgres error itself, also when wrapped (Drizzle's DrizzleQueryError
 * puts it in `cause`; its own message holds the query and every parameter).
 */
function postgresError(error: unknown): PgError | undefined {
	for (let e = error, depth = 0; e && depth < 5; depth++) {
		const { code, message } = e as { code?: unknown; message?: unknown };
		if (typeof code === 'string' && /^[0-9A-Z]{5}$/.test(code)) {
			return { code, message: typeof message === 'string' ? message : '' };
		}
		e = (e as { cause?: unknown }).cause;
	}
	return undefined;
}

export function isPoison(error: unknown): boolean {
	const code = postgresError(error)?.code;
	return code !== undefined && DETERMINISTIC.includes(code.slice(0, 2));
}

/** The message's own id when it has a usable one, else a new one. */
function idOf(raw: unknown): string {
	const id =
		raw && typeof raw === 'object' ? (raw as { id?: unknown }).id : undefined;
	return typeof id === 'string' &&
		id.length > 0 &&
		id.length <= limits.id &&
		storable(id)
		? id
		: ulid.generate();
}

/**
 * A message that never made it into `notifications` — invalid JSON, valid
 * JSON not matching the notification shape, or one Postgres can't store
 * (spec §8 poison-message guard). Recorded into `failed_notifications` +
 * `failures` so it's auditable — scrubbed, because the bad characters that
 * made it poison would fail this write too. `max_attempts: 0` marks
 * "rejected before any attempt", distinct from a row that tried and ran out
 * of attempts. Keeps the message's own id when it has one, so the status API
 * answers for it and a redelivery is skipped.
 */
async function reject(
	context: { topic: string; partition: number; offset: string },
	raw: unknown,
	reason: string,
	id: string = idOf(raw),
): Promise<void> {
	const channel =
		raw &&
		typeof raw === 'object' &&
		typeof (raw as { channel?: unknown }).channel === 'string'
			? scrub((raw as { channel: string }).channel)
			: 'unknown';
	const clean = scrubJSON(raw);
	const payload: Record<string, unknown> =
		clean && typeof clean === 'object' && !Array.isArray(clean)
			? (clean as Record<string, unknown>)
			: { raw: clean };

	await pg().transaction(async (tx) => {
		const inserted = await tx
			.insert(failed_notifications)
			.values({
				id,
				channel,
				payload,
				current_attempt: 0,
				max_attempts: 0,
				created_at: new Date(),
				updated_at: new Date(),
			})
			.onConflictDoNothing({ target: failed_notifications.id })
			.returning({ id: failed_notifications.id });
		if (!inserted.length) return; // a redelivery of one already rejected
		await tx.insert(failures).values({
			id: ulid.generate(),
			notification_id: id,
			reason: scrub(reason),
			attempt: 0,
			source: 'async',
		});
	});
	log.error(
		{ ...context, id, reason: scrub(reason) },
		'notifications.consumer: message rejected — recorded in failed_notifications',
	);
}

/**
 * Poison-message guard + dispatch for one Kafka message, tagged
 * `source: 'async'`. Anything that can never succeed on redelivery (bad
 * JSON, a bad shape, data Postgres refuses) is recorded and the offset
 * commits. A genuine infra error (DB down, etc. — not a provider send
 * failure, `send()` already handles that) propagates, so kafkajs doesn't
 * commit the offset and Kafka redelivers once it recovers (spec §3, §8).
 */
export async function onEachMessage({
	topic,
	partition,
	message,
}: EachMessagePayload): Promise<void> {
	if (!message.value) return;

	const context = { topic, partition, offset: message.offset };

	let raw: unknown;
	try {
		raw = JSON.parse(message.value.toString());
	} catch (err) {
		await reject(
			context,
			message.value.toString(),
			`unparseable JSON: ${describe(err)}`,
		);
		return;
	}

	const parsed = t.safeParse(schema$notification.message, raw);
	if (!parsed.success) {
		const reason = parsed.issues.map((issue) => issue.message).join('; ');
		await reject(context, raw, `schema validation failed: ${reason}`);
		return;
	}

	const { v: _version, ...input } = parsed.output;
	log.info(
		{ id: input.id, topic, partition, offset: message.offset },
		'notifications.consumer: message received',
	);
	try {
		await send(
			{ ...input, maxAttempts: config.notification.maxAttempts },
			{ source: 'async' },
		);
	} catch (error) {
		const pgError = postgresError(error);
		if (!pgError || !isPoison(error)) throw error;
		await reject(
			context,
			raw,
			`not storable: ${pgError.message} (SQLSTATE ${pgError.code})`,
			input.id,
		);
	}
}
