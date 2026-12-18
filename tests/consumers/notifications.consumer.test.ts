import { describe, expect, it, spyOn } from 'bun:test';
import { config } from '@config';
import { onEachMessage } from '@consumers/notifications.consumer';
import type { EachMessagePayload } from '@rniverse/connectors/kafka';
import { ulid } from '@rniverse/utils/id';
import { t } from '@rniverse/utils/valibot';
import { schema$notification } from '@schema/api/notification.schema';
import { store } from '@services/notification/orchestrator';
import { email, fake, getApp, resend, rows, UNVERIFIED_FROM } from '../utils';

/** A kafkajs message as the consumer receives it — called directly, no broker. */
function message(value: string | null): EachMessagePayload {
	return {
		topic: 'notify-test',
		partition: 0,
		message: {
			value: value === null ? null : Buffer.from(value),
			offset: '7',
		},
	} as unknown as EachMessagePayload;
}

/** The one failed_notifications row a rejection wrote. */
async function rejected() {
	const { pg } = await import('@connections');
	const { failed_notifications } = await import('@db/schema');
	const all = await pg().select().from(failed_notifications);
	expect(all).toHaveLength(1);
	return all[0]!;
}

describe('notifications consumer — onEachMessage', () => {
	it('a valid message is sent, tagged source async', async () => {
		await getApp();
		const id = ulid.generate();
		await onEachMessage(
			message(JSON.stringify({ id, ...email('consumer-ok') })),
		);
		expect((await rows.notification(id))?.status).toBe('sent');
	});

	it('an empty message is skipped', async () => {
		const calls = resend.mock.calls.length;
		await onEachMessage(message(null));
		expect(resend.mock.calls.length).toBe(calls);
	});

	it('invalid JSON is rejected into failed_notifications — never retried', async () => {
		await onEachMessage(message('{ not json'));
		const row = await rejected();
		expect(row.channel).toBe('unknown');
		expect(row.max_attempts).toBe(0);
		expect(row.payload).toEqual({ raw: '{ not json' });
		const [audit] = await rows.failures(row.id);
		expect(audit?.reason).toStartWith('unparseable JSON');
		expect(audit?.source).toBe('async');
	});

	it('a wrong shape is rejected, keeping the channel it could read', async () => {
		await onEachMessage(
			message(JSON.stringify({ channel: 'email', payload: { to: ['x'] } })),
		);
		const row = await rejected();
		expect(row.channel).toBe('email');
		const [audit] = await rows.failures(row.id);
		expect(audit?.reason).toStartWith('schema validation failed');
	});

	it('a non-object payload is wrapped as { raw }', async () => {
		await onEachMessage(message('[1,2]'));
		const row = await rejected();
		expect(row.payload).toEqual({ raw: [1, 2] });
		expect(row.channel).toBe('unknown');
	});

	it('a rejection never calls the provider', async () => {
		const calls = resend.mock.calls.length;
		await onEachMessage(message('nope'));
		expect(resend.mock.calls.length).toBe(calls);
	});

	it('a NUL in the html is rejected before anything is sent — redelivered, still never sent', async () => {
		const id = ulid.generate();
		const poison = JSON.stringify({
			id,
			channel: 'email',
			payload: { to: ['a@b.co'], subject: 's', html: 'a\u0000b' },
		});
		expect(poison).toContain('\\u0000');
		const calls = resend.mock.calls.length;
		await onEachMessage(message(poison));
		await onEachMessage(message(poison)); // Kafka redelivers
		expect(resend.mock.calls.length).toBe(calls);
		const row = await rejected();
		expect(row.id).toBe(id);
		const [audit] = await rows.failures(id);
		expect(audit?.reason).toStartWith('schema validation failed');
		expect(audit?.reason).not.toContain('\u0000');
	});

	it('data Postgres refuses (past a validation gap) is poison: recorded, offset commits, provider called exactly once across the partition', async () => {
		// Simulate a gap in validation: the consumer's schema lets the NUL
		// through, so only Postgres catches it.
		const strict = schema$notification.message;
		const loose = t.object({
			id: t.string(),
			channel: t.literal('email'),
			payload: t.object({
				to: t.array(t.string()),
				subject: t.string(),
				html: t.string(),
			}),
		});
		schema$notification.message = loose as unknown as typeof strict;
		const calls = resend.mock.calls.length;
		try {
			const id = ulid.generate();
			const poison = message(
				JSON.stringify({
					id,
					channel: 'email',
					payload: { to: ['a@b.co'], subject: 's', html: 'a\u0000b' },
				}),
			);
			await onEachMessage(poison); // must not throw: a throw = redelivery
			await onEachMessage(poison); // a redelivery anyway: skipped
			expect(resend.mock.calls.length).toBe(calls);
			const row = await rejected();
			expect(row.id).toBe(id);
			const [audit] = await rows.failures(id);
			expect(audit?.reason).toStartWith('not storable');
			expect(audit?.reason).toContain('22P05');
		} finally {
			schema$notification.message = strict;
		}
		// The partition isn't stuck: the next message goes out, once.
		const next = ulid.generate();
		await onEachMessage(
			message(JSON.stringify({ id: next, ...email('after') })),
		);
		expect(resend.mock.calls.length).toBe(calls + 1);
		expect((await rows.notification(next))?.status).toBe('sent');
	});

	it('a genuine infra error still propagates, so Kafka redelivers', async () => {
		const claim = spyOn(store, 'claim').mockRejectedValueOnce(
			new Error('connection refused'),
		);
		try {
			const id = ulid.generate();
			await expect(
				onEachMessage(message(JSON.stringify({ id, ...email('infra') }))),
			).rejects.toThrow('connection refused');
			expect(fake.requests).toHaveLength(0);
		} finally {
			claim.mockRestore();
		}
	});

	it('an async notification gets the configured max_attempts', async () => {
		const id = ulid.generate();
		await onEachMessage(
			message(
				JSON.stringify({
					v: 1,
					id,
					...email('async-attempts', { from: UNVERIFIED_FROM }),
				}),
			),
		);
		const row = await rows.notification(id);
		expect(row?.status).toBe('pending');
		expect(row?.max_attempts).toBe(config.notification.maxAttempts);
		expect(config.notification.maxAttempts).toBeGreaterThan(1);
	});
});
