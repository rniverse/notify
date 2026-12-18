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
import {
	isDeterministic,
	NotStorableError,
	postgresError,
} from '@utils/postgres';
import { scrub } from '@utils/text';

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

/** How much of a rejected message's body is kept for the audit. */
export const RAW_LIMIT = 64 * 1024;
/** How much of a rejection reason is kept (a valibot issue can quote a huge value). */
const REASON_LIMIT = 4 * 1024;

/** `value` cut to `max` characters, then made storable. */
function clip(value: string, max: number): string {
	return scrub(value.length > max ? `${value.slice(0, max)}…` : value);
}

/**
 * A message that never made it into `notifications` — invalid JSON, valid
 * JSON not matching the notification shape, or one Postgres can't store
 * (spec §8 poison-message guard). Recorded into `failed_notifications` +
 * `failures` so it's auditable. The payload kept is the start of the raw
 * body as one string (`{ raw, length, truncated }`), never the parsed value:
 * a string has no nesting for Postgres (or a recursive walk) to choke on,
 * and it is scrubbed, because the bad characters that made the message
 * poison would fail this write too. `max_attempts: 0` marks "rejected
 * before any attempt", distinct from a row that tried and ran out of
 * attempts. Keeps the message's own id when it has one, so the status API
 * answers for it and a redelivery is skipped.
 *
 * Never throws for bad data: if Postgres still refuses the record (class
 * 22/54), a minimal one without the body is written instead, and if even
 * that is refused, the rejection is only logged — the offset must commit.
 * An infra error (Postgres down) still throws, so Kafka redelivers.
 */
async function reject(
	context: { topic: string; partition: number; offset: string },
	message: { text: string; parsed?: unknown },
	reason: string,
	id: string = idOf(message.parsed),
): Promise<void> {
	const { text, parsed } = message;
	const channel =
		parsed &&
		typeof parsed === 'object' &&
		typeof (parsed as { channel?: unknown }).channel === 'string'
			? clip((parsed as { channel: string }).channel, 64)
			: 'unknown';
	const why = clip(reason, REASON_LIMIT);
	const full = {
		channel,
		payload: {
			raw: clip(text, RAW_LIMIT),
			length: text.length,
			truncated: text.length > RAW_LIMIT,
		},
		reason: why,
	};

	try {
		await record(id, full);
	} catch (error) {
		if (!isDeterministic(error)) throw error;
		log.warn(
			{ ...context, id, code: postgresError(error)?.code },
			'notifications.consumer: rejected message not storable — recording without its body',
		);
		try {
			await record(id, {
				channel: 'unknown',
				payload: { raw: null, length: text.length, truncated: true },
				reason: `${why} (body not storable: SQLSTATE ${postgresError(error)?.code})`,
			});
		} catch (again) {
			if (!isDeterministic(again)) throw again;
			log.error(
				{ ...context, id, code: postgresError(again)?.code, reason: why },
				'notifications.consumer: message rejected — could not be recorded at all',
			);
			return;
		}
	}
	log.error(
		{ ...context, id, reason: why },
		'notifications.consumer: message rejected — recorded in failed_notifications',
	);
}

/** One rejection: the failed row and its audit row, in one transaction. */
async function record(
	id: string,
	entry: {
		channel: string;
		payload: Record<string, unknown>;
		reason: string;
	},
): Promise<void> {
	await pg().transaction(async (tx) => {
		const inserted = await tx
			.insert(failed_notifications)
			.values({
				id,
				channel: entry.channel,
				payload: entry.payload,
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
			reason: entry.reason,
			attempt: 0,
			source: 'async',
		});
	});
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
	const text = message.value.toString();

	let parsed: unknown;
	try {
		parsed = JSON.parse(text);
	} catch (err) {
		await reject(context, { text }, `unparseable JSON: ${describe(err)}`);
		return;
	}

	const valid = t.safeParse(schema$notification.message, parsed);
	if (!valid.success) {
		const reason = valid.issues.map((issue) => issue.message).join('; ');
		await reject(
			context,
			{ text, parsed },
			`schema validation failed: ${reason}`,
		);
		return;
	}

	const { v: _version, expiresAt, ...input } = valid.output;
	log.info(
		{ id: input.id, topic, partition, offset: message.offset },
		'notifications.consumer: message received',
	);
	try {
		await send(
			{
				...input,
				maxAttempts: config.notification.maxAttempts,
				...(expiresAt ? { expiresAt: new Date(expiresAt) } : {}),
			},
			{ source: 'async' },
		);
	} catch (error) {
		// Only what Postgres refused before anything was sent: the same error
		// after a dispatch is rethrown like an outage (the email may be out).
		if (!(error instanceof NotStorableError)) throw error;
		await reject(
			context,
			{ text, parsed },
			`not storable: ${error.message} (SQLSTATE ${error.code})`,
			input.id,
		);
	}
}
