import { config } from '@config';
import { mail } from '@connections';
import { timeout } from '@rniverse/utils/resilience';
import { err, ok, type Result } from '@rniverse/utils/result';
import type { EmailPayload } from '@schema/api/notification.schema';

// Deliberately returns a Result rather than throwing, unlike aham's
// service$email — a provider failure here is an expected, recoverable
// outcome that notification.send() (§7) needs to inspect to decide
// pending vs. failed_notifications, not something that should bubble as an
// HTTP 500.
//
// `idempotencyKey` (the notification id) makes a redelivered or retried send
// a no-op at Resend instead of a second email.
async function send(
	payload: EmailPayload,
	idempotencyKey?: string,
): Promise<Result<{ id: string }>> {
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
		if (error) return err(error);
		return ok(data as { id: string });
	} catch (error) {
		// A timeout or network failure is the same recoverable outcome as an
		// API error: the caller decides pending vs. failed.
		return err(error);
	}
}

export const service$email = { send };
