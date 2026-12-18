import type { EmailPayload } from './api/notification.schema';

export type NotificationChannel = 'email';

export type NotificationInput = {
	id: string;
	channel: NotificationChannel;
	payload: EmailPayload;
	// Only apply on the first attempt for `id` — an existing row's own
	// max_attempts/expires_at win, so a retry can't change the terms.
	maxAttempts?: number;
	expiresAt?: Date;
};

export type SendSource = 'async' | 'sync' | 'cron' | 'manual';
export type SendOpts = { source?: SendSource };

/**
 * - `sent`: the provider accepted it (now or on an earlier attempt).
 * - `pending`: not sent yet, and will be retried by the sweep under the same
 *   id — a transient failure (timeout, 429, 5xx, network) whose outcome may
 *   even be a delivered email, or a definite failure with attempts left.
 * - `failed`: given up on; the row is in `failed_notifications`.
 *
 * `rateLimited` is set when the provider answered 429, so a caller sending a
 * batch can stop early.
 */
export type SendOutcome = {
	status: 'sent' | 'pending' | 'failed';
	id: string;
	rateLimited?: boolean;
};
