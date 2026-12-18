import { config } from '@config';
import { mail } from '@connections';
import { timeout } from '@rniverse/utils/resilience';
import { err, ok, type Result } from '@rniverse/utils/result';
import type { EmailPayload } from '@schema/api/notification.schema';

/**
 * Why a send didn't succeed. `retryable` is false only for a definite
 * rejection (a 4xx other than 409 concurrent/429) — the email was not sent
 * and sending the same thing again won't change that. Everything else (a
 * timeout, a network failure, 429, 5xx, a concurrent request under the same
 * idempotency key) is retryable: the outcome is unknown or temporary, so the
 * notification stays pending and is sent again later under the same key.
 */
export type ProviderError = {
	retryable: boolean;
	/** 429: the provider asked us to slow down. */
	rateLimited: boolean;
	reason: string;
};

type ResendError = { name?: unknown; statusCode?: unknown; message?: unknown };

/** `name (statusCode): message` — never `[object Object]`. */
export function describe(error: unknown): string {
	if (error instanceof Error) return `${error.name}: ${error.message}`;
	if (error && typeof error === 'object') {
		const { name, statusCode, message } = error as ResendError;
		const head = [
			typeof name === 'string' ? name : 'error',
			typeof statusCode === 'number' ? `(${statusCode})` : '',
		]
			.filter(Boolean)
			.join(' ');
		return typeof message === 'string' ? `${head}: ${message}` : head;
	}
	return String(error);
}

/** Classify what Resend's SDK returned (it returns API errors, never throws them). */
export function classify(error: unknown): ProviderError {
	const reason = describe(error);
	if (error instanceof Error) {
		// Timed out or threw: the request may still have reached Resend.
		return { retryable: true, rateLimited: false, reason };
	}
	const { name, statusCode } = (error ?? {}) as ResendError;
	if (typeof statusCode !== 'number') {
		// The SDK reports a network failure as statusCode null.
		return { retryable: true, rateLimited: false, reason };
	}
	if (statusCode === 429) return { retryable: true, rateLimited: true, reason };
	if (statusCode >= 500) return { retryable: true, rateLimited: false, reason };
	// The same idempotency key is still in flight elsewhere — its result
	// decides; ask again later.
	if (statusCode === 409 && name === 'concurrent_idempotent_requests') {
		return { retryable: true, rateLimited: false, reason };
	}
	return { retryable: false, rateLimited: false, reason };
}

// Deliberately returns a Result rather than throwing, unlike aham's
// service$email — a provider failure here is an expected, recoverable
// outcome that notification.send() (§7) needs to inspect to decide
// pending vs. failed_notifications, not something that should bubble as an
// HTTP 500.
//
// `idempotencyKey` (the notification id) makes a redelivered or retried send
// a no-op at Resend instead of a second email. The timeout only bounds our
// wait: the SDK takes no abort signal, so a timed-out request may still
// complete — which is why a timeout is retryable, never a failure.
async function send(
	payload: EmailPayload,
	idempotencyKey?: string,
): Promise<Result<{ id: string }, ProviderError>> {
	const client = mail();
	try {
		const { data, error } = await timeout(
			() =>
				client.send(
					{
						from: payload.from ?? config.resend.from,
						to: payload.to,
						subject: payload.subject,
						html: payload.html,
					},
					{ idempotencyKey },
				),
			config.resend.timeoutMs,
		);
		if (error || !data) return err(classify(error));
		return ok({ id: data.id });
	} catch (error) {
		return err(classify(error));
	}
}

export const service$email = { send };
