import { describe, expect, it } from 'bun:test';
import { idFor } from '@api/notification.api';
import { enum$error } from '@enums/errors.enum';
import { limits } from '@schema/api/notification.schema';
import { service$notification } from '@services';
import { call, email, fake, getApp, rows, UNVERIFIED_FROM } from '../utils';

const SYNC = '/api/notification/send/sync';

describe('POST /api/notification/send/sync', () => {
	it('sends through Resend → 200 sent, row recorded as sent', async () => {
		const app = await getApp();
		const { status, body } = await call(app, 'POST', SYNC, {
			body: email('sync-ok'),
		});
		expect(status).toBe(200);
		expect(body.ok).toBe(true);
		expect(body.data.status).toBe('sent');

		const row = await rows.notification(body.data.id);
		expect(row?.status).toBe('sent');
		expect(row?.current_attempt).toBe(1);
		expect(await rows.failures(body.data.id)).toHaveLength(0);
	});

	it('a provider failure → 502 NOTIFICATION_SEND_FAILED, moved to failed_notifications with a sync failure row', async () => {
		const app = await getApp();
		const before = Date.now();
		const { status, body } = await call(app, 'POST', SYNC, {
			body: email('sync-fail', { from: UNVERIFIED_FROM }),
		});
		expect(status).toBe(502);
		expect(body.error.code).toBe(enum$error.codes.NOTIFICATION_SEND_FAILED);

		// The id isn't in the error body — find the one row this call made.
		const { pg } = await import('@connections');
		const { failed_notifications } = await import('@db/schema');
		const [failed] = await pg().select().from(failed_notifications);
		expect(failed?.status).toBe('failed');
		expect(failed?.current_attempt).toBe(1);
		expect(failed?.created_at.getTime()).toBeGreaterThanOrEqual(before - 1_000);
		const audit = await rows.failures(failed!.id);
		expect(audit).toHaveLength(1);
		expect(audit[0]?.source).toBe('sync');
		expect(audit[0]?.reason).toBe(
			'validation_error (403): The example.com domain is not verified.',
		);
	});

	it('a timeout → 202 pending (not 502): kept for the sweep under the same id', async () => {
		const app = await getApp();
		process.env.RESEND_TIMEOUT_MS = '1000';
		try {
			fake.next({ delayMs: 1_500 });
			const { status, body } = await call(app, 'POST', SYNC, {
				body: email('sync-timeout'),
			});
			expect(status).toBe(202);
			expect(body.ok).toBe(true);
			expect(body.data.status).toBe('pending');
			const row = await rows.notification(body.data.id);
			expect(row?.status).toBe('pending');
			expect(await rows.failed(body.data.id)).toBeUndefined();
		} finally {
			delete process.env.RESEND_TIMEOUT_MS;
		}
	});

	it('a 5xx from the provider → 202 pending', async () => {
		const app = await getApp();
		fake.next({ status: 500 });
		const { status, body } = await call(app, 'POST', SYNC, {
			body: email('sync-5xx'),
		});
		expect(status).toBe(202);
		expect(body.data.status).toBe('pending');
	});

	describe('Idempotency-Key', () => {
		const KEY = 'order-42-receipt';

		it('a client retry with the same key is the same notification, sent once', async () => {
			const app = await getApp();
			const headers = { 'idempotency-key': KEY };
			const first = await call(app, 'POST', SYNC, {
				body: email('ik'),
				headers,
			});
			const again = await call(app, 'POST', SYNC, {
				body: email('ik'),
				headers,
			});
			expect(first.status).toBe(200);
			expect(again.status).toBe(200);
			expect(first.body.data.id).toBe(idFor(KEY));
			expect(again.body.data).toEqual(first.body.data);
			expect(fake.requests).toHaveLength(1);
			expect(fake.requests[0]?.key).toBe(idFor(KEY));
			expect(fake.delivered).toBe(1);
		});

		it('a retry after a timeout resends under the same id: one email', async () => {
			const app = await getApp();
			const headers = { 'idempotency-key': `${KEY}-timeout` };
			process.env.RESEND_TIMEOUT_MS = '1000';
			try {
				fake.next({ delayMs: 1_500 });
				const first = await call(app, 'POST', SYNC, {
					body: email('ik-timeout'),
					headers,
				});
				expect(first.status).toBe(202);
				await Bun.sleep(700); // the provider finishes the first one
				const again = await call(app, 'POST', SYNC, {
					body: email('ik-timeout'),
					headers,
				});
				expect(again.status).toBe(200);
				expect(again.body.data.id).toBe(first.body.data.id);
				expect(fake.delivered).toBe(1);
			} finally {
				delete process.env.RESEND_TIMEOUT_MS;
			}
		});

		it('the same key with a different body → 409', async () => {
			const app = await getApp();
			const headers = { 'idempotency-key': `${KEY}-reused` };
			await call(app, 'POST', SYNC, { body: email('ik-a'), headers });
			const { status, body } = await call(app, 'POST', SYNC, {
				body: email('ik-b'),
				headers,
			});
			expect(status).toBe(409);
			expect(body.error.code).toBe(enum$error.codes.IDEMPOTENCY_KEY_REUSED);
			expect(fake.requests).toHaveLength(1);
		});

		it('a malformed key → 422', async () => {
			const app = await getApp();
			const { status } = await call(app, 'POST', SYNC, {
				body: email('ik-bad'),
				headers: { 'idempotency-key': 'has space' },
			});
			expect(status).toBe(422);
			expect(fake.requests).toHaveLength(0);
		});
	});

	it.each([
		[
			'an invalid recipient',
			{ channel: 'email', payload: { to: ['nope'], subject: 's', html: 'h' } },
		],
		[
			'an unknown channel',
			{ channel: 'sms', payload: { to: ['a@b.co'], subject: 's', html: 'h' } },
		],
		['a missing payload', { channel: 'email' }],
		['an expiresAt that is not a time', { ...email('x'), expiresAt: 'soon' }],
		[
			'an expiresAt without a zone',
			{ ...email('x'), expiresAt: '2030-01-01T00:00:00' },
		],
		...invalid(),
	])('rejects %s → 422', async (_label, body) => {
		const app = await getApp();
		const { status, body: res } = await call(app, 'POST', SYNC, { body });
		expect(status).toBe(422);
		expect(res.error.code).toBe(enum$error.codes.VALIDATION_FAILED);
		expect(fake.requests).toHaveLength(0);
	});

	describe('expiresAt', () => {
		it('already past → never sent, failed (502)', async () => {
			const app = await getApp();
			const { status } = await call(app, 'POST', SYNC, {
				body: {
					...email('sync-expired'),
					expiresAt: new Date(Date.now() - 1_000).toISOString(),
				},
			});
			expect(status).toBe(502);
			expect(fake.requests).toHaveLength(0);
		});

		it('a 202 pending send is not sent by the sweep once it has expired', async () => {
			const app = await getApp();
			fake.next({ status: 503 });
			const { status, body } = await call(app, 'POST', SYNC, {
				body: {
					...email('sync-expires'),
					expiresAt: new Date(Date.now() + 300).toISOString(),
				},
			});
			expect(status).toBe(202);
			const { id } = body.data;
			expect((await rows.notification(id))?.expires_at).toBeInstanceOf(Date);
			await Bun.sleep(400);
			// What the sweep does with it later (same id, its own row's terms).
			const later = await service$notification.send(
				{ id, ...email('sync-expires') },
				{ source: 'cron' },
			);
			expect(later.status).toBe('failed');
			expect(fake.requests).toHaveLength(1);
			const audit = await rows.failures(id);
			expect(audit.at(-1)?.reason).toBe('expired before it could be sent');
		});
	});

	it(`accepts ${limits.recipients} recipients`, async () => {
		const app = await getApp();
		const to = Array.from(
			{ length: limits.recipients },
			(_, i) => `r${i}@b.co`,
		);
		const { status } = await call(app, 'POST', SYNC, {
			body: { channel: 'email', payload: { to, subject: 's', html: 'h' } },
		});
		expect(status).toBe(200);
	});
});

/** Payloads Postgres or a mail header can't take, or past the limits. */
function invalid(): [string, unknown][] {
	const base = { to: ['a@b.co'], subject: 's', html: '<p>h</p>' };
	const body = (payload: Record<string, unknown>) => ({
		channel: 'email',
		payload: { ...base, ...payload },
	});
	return [
		['a NUL in the html', body({ html: 'a\u0000b' })],
		['a NUL in the subject', body({ subject: 'a\u0000b' })],
		['an unpaired surrogate in the html', body({ html: 'a\ud800b' })],
		['a CR/LF in the subject', body({ subject: 'hi\r\nBcc: x@y.co' })],
		['a CR/LF in from', body({ from: 'a@b.co\r\nBcc: x@y.co' })],
		['no recipients', body({ to: [] })],
		[
			'too many recipients',
			body({
				to: Array.from(
					{ length: limits.recipients + 1 },
					(_, i) => `r${i}@b.co`,
				),
			}),
		],
		['an empty subject', body({ subject: '' })],
		[
			'a subject past the limit',
			body({ subject: 'x'.repeat(limits.subject + 1) }),
		],
		['html past the limit', body({ html: 'x'.repeat(limits.html + 1) })],
	];
}
