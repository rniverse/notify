import { describe, expect, it } from 'bun:test';
import { TimeoutError } from '@rniverse/utils/resilience';
import { classify, describe as reason } from '@services/email.service';

describe('email.service — provider errors', () => {
	it('reads as name (status): message, never [object Object]', () => {
		expect(
			reason({ name: 'validation_error', statusCode: 422, message: 'bad to' }),
		).toBe('validation_error (422): bad to');
		expect(reason(new TimeoutError(1000))).toStartWith('TimeoutError');
	});

	it.each([
		['a timeout', new TimeoutError(1000), true],
		[
			'a network failure',
			{ name: 'application_error', statusCode: null },
			true,
		],
		['429', { name: 'rate_limit_exceeded', statusCode: 429 }, true],
		['500', { name: 'internal_server_error', statusCode: 500 }, true],
		[
			'409 in flight',
			{ name: 'concurrent_idempotent_requests', statusCode: 409 },
			true,
		],
		[
			'409 key reused',
			{ name: 'invalid_idempotent_request', statusCode: 409 },
			false,
		],
		[
			'403 unverified domain',
			{ name: 'validation_error', statusCode: 403 },
			false,
		],
		['401 missing key', { name: 'missing_api_key', statusCode: 401 }, true],
		[
			'401 restricted key',
			{ name: 'restricted_api_key', statusCode: 401 },
			true,
		],
		['403 invalid key', { name: 'invalid_api_key', statusCode: 403 }, true],
		['422', { name: 'validation_error', statusCode: 422 }, false],
	])('%s → retryable %p', (_label, error, retryable) => {
		expect(classify(error).retryable).toBe(retryable);
	});

	it('an API key error is our configuration, not the email: misconfigured', () => {
		expect(
			classify({ name: 'invalid_api_key', statusCode: 403 }).misconfigured,
		).toBe(true);
		expect(
			classify({ name: 'restricted_api_key', statusCode: 401 }).misconfigured,
		).toBe(true);
		expect(
			classify({ name: 'validation_error', statusCode: 403 }).misconfigured,
		).toBe(false);
		expect(classify({ statusCode: 503 }).misconfigured).toBe(false);
	});

	it('only 429 is rate limited', () => {
		expect(classify({ statusCode: 429 }).rateLimited).toBe(true);
		expect(classify({ statusCode: 503 }).rateLimited).toBe(false);
	});
});
