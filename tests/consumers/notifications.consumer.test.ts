import { describe, expect, it, spyOn } from 'bun:test';
import { config } from '@config';
import { pg } from '@connections';
import { onEachMessage, RAW_LIMIT } from '@consumers/notifications.consumer';
import { DrizzleQueryError } from '@rniverse/connectors/drizzle';
import type { EachMessagePayload } from '@rniverse/connectors/kafka';
import { postgres } from '@rniverse/connectors/postgres';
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

/** What Drizzle throws for a Postgres error: the PostgresError in `cause`. */
function postgresFailure(code: string, text: string): Error {
	const PostgresError = postgres.PostgresError as unknown as new (fields: {
		message: string;
		code: string;
		severity: string;
	}) => Error;
	return new DrizzleQueryError(
		'insert into ...',
		[],
		new PostgresError({ message: text, code, severity: 'ERROR' }),
	);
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
		expect(row.payload).toEqual({
			raw: '{ not json',
			length: 10,
			truncated: false,
		});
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

	it('the raw body is kept as a string, never the parsed value', async () => {
		await onEachMessage(message('[1,2]'));
		const row = await rejected();
		expect(row.payload).toEqual({ raw: '[1,2]', length: 5, truncated: false });
		expect(row.channel).toBe('unknown');
	});

	it('a 100k-deep nested message is rejected and recorded; the partition moves on', async () => {
		const id = ulid.generate();
		const depth = 100_000;
		const text = `{"id":"${id}","channel":"email","payload":${'['.repeat(depth)}${']'.repeat(depth)}}`;
		await onEachMessage(message(text)); // must not throw: a throw = redelivery
		const row = await rejected();
		expect(row.id).toBe(id);
		expect(row.payload).toEqual({
			raw: `${text.slice(0, RAW_LIMIT)}…`,
			length: text.length,
			truncated: true,
		});
		const [audit] = await rows.failures(id);
		expect(audit?.reason).toStartWith('schema validation failed');
		// The next message still goes out.
		const next = ulid.generate();
		await onEachMessage(
			message(JSON.stringify({ id: next, ...email('after-deep') })),
		);
		expect((await rows.notification(next))?.status).toBe('sent');
	});

	it('a rejection Postgres still refuses is recorded without its body, never thrown', async () => {
		const db = pg();
		const tx = spyOn(db, 'transaction').mockRejectedValueOnce(
			postgresFailure('54001', 'stack depth limit exceeded'),
		);
		try {
			await onEachMessage(message('{ not json'));
		} finally {
			tx.mockRestore();
		}
		const row = await rejected();
		expect(row.channel).toBe('unknown');
		expect(row.payload).toEqual({ raw: null, length: 10, truncated: true });
		const [audit] = await rows.failures(row.id);
		expect(audit?.reason).toStartWith('unparseable JSON');
		expect(audit?.reason).toContain('SQLSTATE 54001');
	});

	it('a rejection that cannot be recorded at all (bad data both times) is logged and the offset commits', async () => {
		const db = pg();
		const tx = spyOn(db, 'transaction')
			.mockRejectedValueOnce(postgresFailure('54001', 'stack depth'))
			.mockRejectedValueOnce(postgresFailure('22P05', 'unsupported'));
		try {
			await onEachMessage(message('{ not json')); // resolves: the offset commits
		} finally {
			tx.mockRestore();
		}
		const { failed_notifications } = await import('@db/schema');
		expect(await pg().select().from(failed_notifications)).toHaveLength(0);
	});

	it('a rejection hitting an outage throws, so Kafka redelivers', async () => {
		const db = pg();
		const tx = spyOn(db, 'transaction').mockRejectedValueOnce(
			postgresFailure('57P01', 'terminating connection'),
		);
		try {
			await expect(onEachMessage(message('{ not json'))).rejects.toThrow();
		} finally {
			tx.mockRestore();
		}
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

	it.each([
		['08006', 'connection failure'],
		['57P01', 'terminating connection due to administrator command'],
	])(
		'a Postgres outage (SQLSTATE %s) before the send propagates, so Kafka redelivers',
		async (code, text) => {
			const claim = spyOn(store, 'claim').mockRejectedValueOnce(
				postgresFailure(code, text),
			);
			try {
				const id = ulid.generate();
				await expect(
					onEachMessage(message(JSON.stringify({ id, ...email('outage') }))),
				).rejects.toThrow();
				expect(fake.requests).toHaveLength(0);
				expect(await rows.failed(id)).toBeUndefined();
			} finally {
				claim.mockRestore();
			}
		},
	);

	it('bad-data errors after the send are not poison: rethrown, never recorded as unsent', async () => {
		const sent = spyOn(store, 'sent').mockRejectedValueOnce(
			postgresFailure('22P05', 'unsupported Unicode escape sequence'),
		);
		try {
			const id = ulid.generate();
			await expect(
				onEachMessage(message(JSON.stringify({ id, ...email('after-send') }))),
			).rejects.toThrow();
			expect(fake.requests).toHaveLength(1);
			expect(await rows.failed(id)).toBeUndefined();
			expect((await rows.notification(id))?.status).toBe('pending');
		} finally {
			sent.mockRestore();
		}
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

	it('a message past its expiresAt is failed, never sent', async () => {
		const id = ulid.generate();
		await onEachMessage(
			message(
				JSON.stringify({
					v: 1,
					id,
					...email('consumer-expired'),
					expiresAt: new Date(Date.now() - 1_000).toISOString(),
				}),
			),
		);
		expect(fake.requests).toHaveLength(0);
		expect((await rows.failed(id))?.expires_at).toBeInstanceOf(Date);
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
