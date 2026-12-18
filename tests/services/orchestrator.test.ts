import { describe, expect, it } from 'bun:test';
import { pg } from '@connections';
import { failed_notifications, notifications } from '@db/schema';
import { ulid } from '@rniverse/utils/id';
import { service$notification } from '@services';
import {
	IDEMPOTENCY_WINDOW_MS,
	store,
} from '@services/notification/orchestrator';
import {
	email,
	fake,
	getApp,
	resend,
	rows,
	UNVERIFIED_FROM,
	until,
} from '../utils';

const failing = (label: string) => email(label, { from: UNVERIFIED_FROM });

describe('service$notification.send', () => {
	it('an already-sent id is skipped without calling the provider', async () => {
		await getApp();
		const id = ulid.generate();
		expect(
			(await service$notification.send({ id, ...email('dup') })).status,
		).toBe('sent');
		const calls = resend.mock.calls.length;
		const again = await service$notification.send({ id, ...email('dup') });
		expect(again).toEqual({ status: 'sent', id });
		expect(resend.mock.calls.length).toBe(calls);
	});

	it('a redelivered id that already failed for good is skipped, not resent', async () => {
		await getApp();
		const id = ulid.generate();
		const { channel, payload } = email('given-up');
		await pg().insert(failed_notifications).values({
			id,
			channel,
			payload,
			current_attempt: 1,
			max_attempts: 1,
			created_at: new Date(),
			updated_at: new Date(),
		});
		const calls = resend.mock.calls.length;
		const again = await service$notification.send({ id, channel, payload });
		expect(again).toEqual({ status: 'failed', id });
		expect(resend.mock.calls.length).toBe(calls);
	});

	it('a failure with attempts left → pending, attempt counted, audit row with the source', async () => {
		const id = ulid.generate();
		const outcome = await service$notification.send(
			{ id, ...failing('retry-left'), maxAttempts: 3 },
			{ source: 'cron' },
		);
		expect(outcome.status).toBe('pending');
		const row = await rows.notification(id);
		expect(row?.status).toBe('pending');
		expect(row?.current_attempt).toBe(1);
		expect(row?.max_attempts).toBe(3);
		const audit = await rows.failures(id);
		expect(audit.map((f) => [f.attempt, f.source])).toEqual([[1, 'cron']]);
	});

	it('a pending row that later succeeds → sent, attempt carried on', async () => {
		const id = ulid.generate();
		fake.next({ status: 422, name: 'validation_error' }); // a definite rejection
		await service$notification.send({
			id,
			...email('then-ok'),
			maxAttempts: 3,
		});
		const outcome = await service$notification.send({
			id,
			...email('then-ok'),
		});
		expect(outcome.status).toBe('sent');
		const row = await rows.notification(id);
		expect(row?.status).toBe('sent');
		expect(row?.current_attempt).toBe(2);
	});

	it('a later send under the same id sends the stored body, never its own', async () => {
		const id = ulid.generate();
		fake.next({ status: 503 });
		await service$notification.send({ id, ...email('stored-first') });
		const outcome = await service$notification.send({
			id,
			...email('a-different-body'),
		});
		expect(outcome.status).toBe('sent');
		expect(fake.requests.map((r) => r.body.subject)).toEqual([
			'notify test: stored-first',
			'notify test: stored-first',
		]);
	});

	it('the last attempt failing moves the row to failed_notifications', async () => {
		const id = ulid.generate();
		await service$notification.send({
			id,
			...failing('exhaust'),
			maxAttempts: 2,
		});
		await service$notification.send({ id, ...failing('exhaust') });
		expect(await rows.notification(id)).toBeUndefined();
		const failed = await rows.failed(id);
		expect(failed?.current_attempt).toBe(2);
		expect(failed?.max_attempts).toBe(2);
		expect(await rows.failures(id)).toHaveLength(2);
	});

	it("an existing row's max_attempts wins over a later call's", async () => {
		const id = ulid.generate();
		await service$notification.send({
			id,
			...failing('terms'),
			maxAttempts: 2,
		});
		await service$notification.send({
			id,
			...failing('terms'),
			maxAttempts: 10,
		});
		expect(await rows.failed(id)).toBeDefined();
	});

	it('an expired notification is never sent: failed before any attempt, attempts left or not', async () => {
		const id = ulid.generate();
		const outcome = await service$notification.send({
			id,
			...email('expired'),
			maxAttempts: 5,
			expiresAt: new Date(Date.now() - 60_000),
		});
		expect(outcome.status).toBe('failed');
		expect(fake.requests).toHaveLength(0);
		const failed = await rows.failed(id);
		expect(failed?.current_attempt).toBe(0);
		expect(failed?.expires_at).toBeTruthy();
		const [audit] = await rows.failures(id);
		expect(audit?.reason).toBe('expired before it could be sent');
	});

	it('a pending row past the idempotency window is failed, not sent again', async () => {
		const id = ulid.generate();
		const created = new Date(Date.now() - IDEMPOTENCY_WINDOW_MS - 60_000);
		await pg()
			.insert(notifications)
			.values({
				id,
				...email('window'),
				current_attempt: 1,
				max_attempts: 5,
				created_at: created,
				updated_at: created,
			});
		const outcome = await service$notification.send({ id, ...email('window') });
		expect(outcome.status).toBe('failed');
		expect(fake.requests).toHaveLength(0);
		expect(await rows.notification(id)).toBeUndefined();
		const [audit] = await rows.failures(id);
		expect(audit?.reason).toStartWith('idempotency window passed');
	});

	it('sends with the notification id as the Idempotency-Key, every attempt', async () => {
		const id = ulid.generate();
		fake.next({ status: 503 });
		await service$notification.send({ id, ...email('key') });
		await service$notification.send({ id, ...email('key') });
		expect(fake.requests.map((r) => r.key)).toEqual([id, id]);
		expect(fake.delivered).toBe(1);
	});

	it("a provider error's reason reads as name (status): message", async () => {
		const id = ulid.generate();
		await service$notification.send({ id, ...failing('reason') });
		const [audit] = await rows.failures(id);
		expect(audit?.reason).toBe(
			'validation_error (403): The example.com domain is not verified.',
		);
	});

	it('a timeout is an unknown outcome: kept pending, retried under the same id, one email', async () => {
		const id = ulid.generate();
		process.env.RESEND_TIMEOUT_MS = '1000';
		try {
			// The provider answers after we stopped waiting — and did send it.
			fake.next({ delayMs: 1_500 });
			const first = await service$notification.send({
				id,
				...email('timeout'),
			});
			expect(first.status).toBe('pending');
			const row = await rows.notification(id);
			expect(row?.status).toBe('pending');
			expect(row?.current_attempt).toBe(0); // given back: not a real attempt
			expect(await rows.failed(id)).toBeUndefined();
			const [audit] = await rows.failures(id);
			expect(audit?.reason).toStartWith('TimeoutError');
			expect(audit?.attempt).toBe(1);

			await until(() => fake.requests[0]?.status === 200);
			const again = await service$notification.send({
				id,
				...email('timeout'),
			});
			expect(again).toEqual({ status: 'sent', id });
			expect(fake.requests.map((r) => r.key)).toEqual([id, id]);
			expect(fake.delivered).toBe(1);
		} finally {
			delete process.env.RESEND_TIMEOUT_MS;
		}
	});

	it('429 and 5xx use no attempt up: pending even with max_attempts 1', async () => {
		const id = ulid.generate();
		fake.next({ status: 429, name: 'rate_limit_exceeded' }, { status: 503 });
		const limited = await service$notification.send({
			id,
			...email('transient'),
			maxAttempts: 1,
		});
		expect(limited).toEqual({ status: 'pending', id, rateLimited: true });
		const down = await service$notification.send({ id, ...email('transient') });
		expect(down).toEqual({ status: 'pending', id });
		expect(await rows.failed(id)).toBeUndefined();
		const ok = await service$notification.send({ id, ...email('transient') });
		expect(ok.status).toBe('sent');
		expect((await rows.notification(id))?.current_attempt).toBe(1);
	});

	it('transient outcomes never count: after five of them, a definite rejection still has its attempts', async () => {
		const id = ulid.generate();
		fake.next(
			{ status: 503 },
			{ status: 429, name: 'rate_limit_exceeded' },
			{ status: 500 },
			{ status: 502 },
			{ status: 503 },
			{ status: 422, name: 'validation_error' },
		);
		for (let i = 0; i < 5; i++) {
			const outcome = await service$notification.send({
				id,
				...email('transient-then-definite'),
				maxAttempts: 2,
			});
			expect(outcome.status).toBe('pending');
		}
		expect((await rows.notification(id))?.current_attempt).toBe(0);
		const definite = await service$notification.send({
			id,
			...email('transient-then-definite'),
		});
		expect(definite.status).toBe('pending'); // attempt 1 of 2
		expect((await rows.notification(id))?.current_attempt).toBe(1);
		expect(await rows.failed(id)).toBeUndefined();
	});

	it('a refused API key (401, 403 invalid key) is kept pending, not failed — even with max_attempts 1', async () => {
		const id = ulid.generate();
		fake.next(
			{ status: 401, name: 'restricted_api_key' },
			{ status: 403, name: 'invalid_api_key' },
		);
		for (let i = 0; i < 2; i++) {
			const outcome = await service$notification.send({
				id,
				...email('bad-key'),
				maxAttempts: 1,
			});
			expect(outcome.status).toBe('pending');
		}
		expect(await rows.failed(id)).toBeUndefined();
		expect((await rows.notification(id))?.current_attempt).toBe(0);
		expect(
			(await service$notification.send({ id, ...email('bad-key') })).status,
		).toBe('sent');
	});

	it('two sends of one id at once: one email, ends sent, never also failed', async () => {
		const id = ulid.generate();
		// The first holds the key in flight; the second gets 409
		// concurrent_idempotent_requests meanwhile.
		fake.next({ delayMs: 400 });
		const [a, b] = await Promise.all([
			service$notification.send({ id, ...email('race'), maxAttempts: 1 }),
			(async () => {
				await until(() => fake.requests.length === 1, { ms: 2_000 });
				return service$notification.send({
					id,
					...email('race'),
					maxAttempts: 1,
				});
			})(),
		]);
		expect(a.status).toBe('sent');
		expect(b.status).not.toBe('failed');
		expect(fake.requests[1]?.status).toBe(409);
		expect((await rows.notification(id))?.status).toBe('sent');
		expect(await rows.failed(id)).toBeUndefined();
		expect(fake.delivered).toBe(1);
	});

	it('a late pending write or claim never overwrites sent', async () => {
		const id = ulid.generate();
		await service$notification.send({ id, ...email('late') });
		const row = await rows.notification(id);
		expect(row?.status).toBe('sent');
		expect(
			await store.retry(row!, { reason: 'late 503', source: 'cron' }),
		).toBe(false);
		expect(
			await store.claim(
				{ id, ...email('late') },
				{ max_attempts: 1, expires_at: null },
			),
		).toBeUndefined();
		expect(await store.fail(row!, { reason: 'late', source: 'cron' })).toBe(
			false,
		);
		expect((await rows.notification(id))?.status).toBe('sent');
		expect(await rows.failed(id)).toBeUndefined();
	});

	it('source defaults to manual', async () => {
		const id = ulid.generate();
		await service$notification.send({ id, ...failing('manual') });
		const [audit] = await rows.failures(id);
		expect(audit?.source).toBe('manual');
	});
});
