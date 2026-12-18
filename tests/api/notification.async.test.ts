import { describe, expect, it, spyOn } from 'bun:test';
import { idFor } from '@api/notification.api';
import { config } from '@config';
import { kafka } from '@connections';
import { enum$error } from '@enums/errors.enum';
import { service$notification } from '@services';
import {
	call,
	email,
	getApp,
	kafkaReady,
	rows,
	UNVERIFIED_FROM,
	until,
} from '../utils';

const ASYNC = '/api/notification/send/async';
const producer = () =>
	kafka.producers.get(config.kafka.producers.notifier.name);

describe('POST /api/notification/send/async', () => {
	it('publishes to Kafka; the consumer sends it — nothing written before that', async () => {
		const app = await getApp();
		await kafkaReady();
		const { status, body } = await call(app, 'POST', ASYNC, {
			body: email('async-ok'),
		});
		expect(status).toBe(200);
		expect(body.data.status).toBe('accepted');
		const { id } = body.data;

		await until(async () => (await rows.notification(id))?.status === 'sent', {
			ms: 30_000,
		});
		const row = await rows.notification(id);
		expect(row?.current_attempt).toBe(1);
		expect(row?.max_attempts).toBe(config.notification.maxAttempts);
		expect(await rows.failures(id)).toHaveLength(0);
	}, 60_000);

	it('publishes a versioned message, and a slow broker never holds the request: pending row instead', async () => {
		const app = await getApp();
		await kafkaReady();
		process.env.KAFKA_PUBLISH_TIMEOUT_MS = '200';
		const send = spyOn(producer().getInstance(), 'send').mockImplementationOnce(
			() => new Promise(() => {}), // the broker never acknowledges
		);
		try {
			const started = Date.now();
			const expiresAt = new Date(Date.now() + 60_000).toISOString();
			const { status, body } = await call(app, 'POST', ASYNC, {
				body: { ...email('async-slow'), expiresAt },
			});
			expect(status).toBe(200);
			expect(Date.now() - started).toBeLessThan(2_000);
			const sent = send.mock.calls[0]?.[0];
			const value = JSON.parse(String(sent?.messages[0]?.value));
			expect(value).toMatchObject({
				v: 1,
				id: body.data.id,
				channel: 'email',
				expiresAt,
			});
			const row = await rows.notification(body.data.id);
			expect(row?.status).toBe('pending');
			expect(row?.max_attempts).toBe(config.notification.maxAttempts);
		} finally {
			send.mockRestore();
			delete process.env.KAFKA_PUBLISH_TIMEOUT_MS;
		}
	}, 60_000);

	it('a replay with the same Idempotency-Key is the same notification, submitted once', async () => {
		const app = await getApp();
		kafka.breaker.open({ ms: 60_000 }); // fallback rows: the first is visible at once
		const submit = spyOn(service$notification, 'submit');
		try {
			const headers = { 'idempotency-key': 'async-replay-1' };
			const first = await call(app, 'POST', ASYNC, {
				body: email('async-replay'),
				headers,
			});
			const again = await call(app, 'POST', ASYNC, {
				body: email('async-replay'),
				headers,
			});
			expect(again.status).toBe(200);
			expect(again.body.data).toEqual(first.body.data);
			expect(submit).toHaveBeenCalledTimes(1);
		} finally {
			submit.mockRestore();
			kafka.breaker.reset();
			await kafka.health();
		}
	}, 60_000);

	it('the same key with a different body → 409, even while the first is still in Kafka', async () => {
		const app = await getApp();
		// Published, not yet consumed: no row from the consumer yet.
		const submit = spyOn(service$notification, 'submit').mockResolvedValue({
			published: true,
		});
		try {
			const headers = { 'idempotency-key': 'async-reuse-in-flight' };
			const first = await call(app, 'POST', ASYNC, {
				body: email('async-body-1'),
				headers,
			});
			expect(first.status).toBe(200);
			const second = await call(app, 'POST', ASYNC, {
				body: email('async-body-2'),
				headers,
			});
			expect(second.status).toBe(409);
			expect(second.body.error.code).toBe(
				enum$error.codes.IDEMPOTENCY_KEY_REUSED,
			);
			expect(submit).toHaveBeenCalledTimes(1);
			// The key's row holds the first body, so that is what gets sent.
			const row = await rows.notification(first.body.data.id);
			expect(row?.payload).toEqual(email('async-body-1').payload);
		} finally {
			submit.mockRestore();
		}
	});

	it('a replay answers where the notification is: accepted, sent or failed', async () => {
		const app = await getApp();
		const submit = spyOn(service$notification, 'submit').mockResolvedValue({
			published: true,
		});
		try {
			const replay = async (key: string) => {
				const headers = { 'idempotency-key': key };
				await call(app, 'POST', ASYNC, { body: email(key), headers });
				return call(app, 'POST', ASYNC, { body: email(key), headers });
			};
			expect((await replay('replay-pending')).body.data.status).toBe(
				'accepted',
			);
			const sentKey = 'replay-sent';
			await call(app, 'POST', ASYNC, {
				body: email(sentKey),
				headers: { 'idempotency-key': sentKey },
			});
			await service$notification.send({
				id: idFor(sentKey),
				...email(sentKey),
			});
			const sent = await call(app, 'POST', ASYNC, {
				body: email(sentKey),
				headers: { 'idempotency-key': sentKey },
			});
			expect(sent.body.data.status).toBe('sent');
			const failedKey = 'replay-failed';
			const failing = email(failedKey, { from: UNVERIFIED_FROM });
			await call(app, 'POST', ASYNC, {
				body: failing,
				headers: { 'idempotency-key': failedKey },
			});
			// The reserved row has the async max_attempts: use them all up.
			for (let i = 0; i < config.notification.maxAttempts; i++) {
				await service$notification.send({ id: idFor(failedKey), ...failing });
			}
			expect(await rows.failed(idFor(failedKey))).toBeDefined();
			const failed = await call(app, 'POST', ASYNC, {
				body: failing,
				headers: { 'idempotency-key': failedKey },
			});
			expect(failed.status).toBe(200);
			expect(failed.body.data.status).toBe('failed');
		} finally {
			submit.mockRestore();
		}
	});

	it('expiresAt travels in the message and on the fallback row', async () => {
		const app = await getApp();
		const expiresAt = new Date(Date.now() + 60 * 60 * 1000).toISOString();
		kafka.breaker.open({ ms: 60_000 });
		try {
			const { body } = await call(app, 'POST', ASYNC, {
				body: { ...email('async-expires'), expiresAt },
			});
			const row = await rows.notification(body.data.id);
			expect(row?.expires_at?.toISOString()).toBe(expiresAt);
		} finally {
			kafka.breaker.reset();
			await kafka.health();
		}
	}, 60_000);

	it('Kafka down → accepted anyway, written as a pending row right away', async () => {
		const app = await getApp();
		await kafkaReady();
		// Take the connector out of service: its producer follows it to `failed`.
		kafka.breaker.open({ ms: 60_000 });
		try {
			expect(producer().state).toBe('failed');
			const started = Date.now();
			const { status, body } = await call(app, 'POST', ASYNC, {
				body: email('async-down'),
			});
			expect(status).toBe(200);
			expect(body.data.status).toBe('accepted');
			expect(Date.now() - started).toBeLessThan(1_000); // never waits on Kafka

			const row = await rows.notification(body.data.id);
			expect(row?.status).toBe('pending');
			expect(row?.current_attempt).toBe(0);
		} finally {
			kafka.breaker.reset();
			await kafka.health();
		}
		expect(producer().state).toBe('ready');
	}, 60_000);

	it('a failed publish falls back to a pending row', async () => {
		const app = await getApp();
		await kafkaReady();
		const send = spyOn(producer().getInstance(), 'send').mockRejectedValueOnce(
			new Error('broker said no'),
		);
		try {
			const { body } = await call(app, 'POST', ASYNC, {
				body: email('async-publish-fail'),
			});
			expect(send).toHaveBeenCalledTimes(1);
			const row = await rows.notification(body.data.id);
			expect(row?.status).toBe('pending');
		} finally {
			send.mockRestore();
		}
	}, 60_000);

	it('rejects an invalid body → 422', async () => {
		const app = await getApp();
		const { status, body } = await call(app, 'POST', ASYNC, {
			body: { channel: 'email', payload: { to: [] } },
		});
		expect(status).toBe(422);
		expect(body.error.code).toBe(enum$error.codes.VALIDATION_FAILED);
	});
});
