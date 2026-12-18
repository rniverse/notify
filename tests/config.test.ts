import { afterEach, describe, expect, it } from 'bun:test';
import { config } from '@config';

const touched = [
	'RESEND_TIMEOUT_MS',
	'NOTIFICATION_RETRY_EVERY',
	'NOTIFICATION_MAX_ATTEMPTS',
	'PORT',
	'NOTIFICATION_RETRY_BATCH',
];
const saved = Object.fromEntries(touched.map((k) => [k, process.env[k]]));

afterEach(() => {
	for (const k of touched) {
		if (saved[k] === undefined) delete process.env[k];
		else process.env[k] = saved[k];
	}
});

describe('config — a bad value fails loudly, never a silent substitute', () => {
	it.each([
		['RESEND_TIMEOUT_MS', '500', () => config.resend.timeoutMs],
		['RESEND_TIMEOUT_MS', 'abc', () => config.resend.timeoutMs],
		['RESEND_TIMEOUT_MS', '10s', () => config.resend.timeoutMs],
		['NOTIFICATION_MAX_ATTEMPTS', '0', () => config.notification.maxAttempts],
		['NOTIFICATION_RETRY_EVERY', '0s', () => config.jobs.retry.every],
		['NOTIFICATION_RETRY_EVERY', '5 minutes', () => config.jobs.retry.every],
		['PORT', '70000', () => config.server.port],
		['NOTIFICATION_RETRY_BATCH', '0', () => config.jobs.retry.batch],
	])('%s=%s throws', (name, value, read) => {
		process.env[name] = value;
		expect(read).toThrow(name);
	});

	it('a retry interval a send could outlast throws (at least RESEND_TIMEOUT_MS + 1s)', () => {
		process.env.RESEND_TIMEOUT_MS = '10000';
		process.env.NOTIFICATION_RETRY_EVERY = '10s';
		expect(() => config.jobs.retry.every).toThrow('RESEND_TIMEOUT_MS');
		process.env.NOTIFICATION_RETRY_EVERY = '11s';
		expect(config.jobs.retry.every).toBe('11s');
	});

	it('unset → the default; a valid value is used as given', () => {
		delete process.env.RESEND_TIMEOUT_MS;
		expect(config.resend.timeoutMs).toBe(10_000);
		process.env.RESEND_TIMEOUT_MS = '2500';
		expect(config.resend.timeoutMs).toBe(2_500);
		delete process.env.NOTIFICATION_MAX_ATTEMPTS;
		expect(config.notification.maxAttempts).toBe(5);
	});
});
