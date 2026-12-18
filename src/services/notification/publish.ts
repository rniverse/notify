import { config } from '@config';
import { kafka, pg } from '@connections';
import { notifications } from '@db/schema';
import { log } from '@rniverse/utils/logger';
import { timeout } from '@rniverse/utils/resilience';
import type { NotificationChannel } from '@schema/types';

/**
 * Async submission entry point (spec §3, §8). Only place that writes to
 * Postgres *before* Kafka — and only on a publish failure. Happy path:
 * nothing written here, the consumer owns the first row.
 *
 * The publish waits at most `config.kafka.publishTimeoutMs` — a slow broker
 * must not hold the request for kafkajs's own 30s. A publish that timed out
 * may still land; the message and the fallback row then carry the same id,
 * and `notification.send` sends an id at most once (row state + the
 * provider's idempotency key).
 */
export async function submit(input: {
	id: string;
	channel: NotificationChannel;
	payload: unknown;
	expiresAt?: Date;
}): Promise<{ published: boolean }> {
	const { id, channel, payload, expiresAt } = input;
	const PRODUCER = config.kafka.producers.notifier;
	// Not `ready` while Kafka is down or still recovering — it follows the
	// connector's state — so don't wait on it, fall back to the pending row.
	const producer = kafka.producers.get(PRODUCER.name);

	const fallback = async () => {
		await pg()
			.insert(notifications)
			.values({
				id,
				channel,
				payload,
				max_attempts: config.notification.maxAttempts,
				expires_at: expiresAt ?? null,
			})
			// The same id again (a client retry with its Idempotency-Key): one row.
			.onConflictDoNothing({ target: notifications.id });
		return { published: false };
	};

	if (producer.state !== 'ready') {
		log.warn(
			{ id },
			'Kafka producer not available — falling back to pending row',
		);
		return fallback();
	}

	const startedAt = Date.now();
	try {
		await timeout(
			() =>
				producer.getInstance().send({
					topic: PRODUCER.topic,
					// `v`: wire-format version (schema$notification.message).
					messages: [
						{
							value: JSON.stringify({
								v: 1,
								id,
								channel,
								payload,
								...(expiresAt ? { expiresAt: expiresAt.toISOString() } : {}),
							}),
						},
					], // unkeyed — spec §10
				}),
			config.kafka.publishTimeoutMs,
		);
		log.info(
			{ id, publishMs: Date.now() - startedAt },
			'Kafka publish completed',
		);
		return { published: true };
	} catch (err) {
		log.error(
			{ err, id, publishMs: Date.now() - startedAt },
			'Kafka publish failed — falling back to pending row',
		);
		return fallback();
	}
}

/**
 * Write the pending row for a request with an Idempotency-Key before
 * anything else happens to it (publish or send), so the key is taken at
 * once: a second request under it — even while the first is still in Kafka
 * — finds this row and its body (spec §3). Returns false when a row with
 * this id already exists; nothing is changed then.
 */
export async function reserve(input: {
	id: string;
	channel: NotificationChannel;
	payload: unknown;
	maxAttempts: number;
	expiresAt?: Date;
}): Promise<boolean> {
	const inserted = await pg()
		.insert(notifications)
		.values({
			id: input.id,
			channel: input.channel,
			payload: input.payload,
			max_attempts: input.maxAttempts,
			expires_at: input.expiresAt ?? null,
		})
		.onConflictDoNothing({ target: notifications.id })
		.returning({ id: notifications.id });
	return inserted.length > 0;
}
