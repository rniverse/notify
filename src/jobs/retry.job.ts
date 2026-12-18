import { config } from '@config';
import { pg } from '@connections';
import { notifications } from '@db/schema';
import { enum$lock } from '@enums/lock.enum';
import { and, asc, eq, lt, sql } from '@rniverse/connectors/drizzle';
import { runWithContext } from '@rniverse/utils/context';
import { duration } from '@rniverse/utils/duration';
import { log } from '@rniverse/utils/logger';
import type { EmailPayload } from '@schema/api/notification.schema';
import type { NotificationChannel } from '@schema/types';
import { service$notification } from '@services';

// Retry sweep (spec §7, RETRY_CRON). Pending rows — a failed attempt with
// attempts left, or the fallback row written when Kafka was down — are sent
// again here. Without this job a pending row was never sent at all.

/** Rows per sweep, so one sweep can't hold the lock for long. */
const BATCH = 100;

/**
 * One sweep. Runs on at most one instance at a time: the transaction-scoped
 * advisory lock is released when the transaction ends, crash included.
 * A row is only picked once it has sat for a full interval, so a send that
 * is still in flight elsewhere isn't doubled (and the idempotency key covers
 * the rest).
 */
export async function sweep(): Promise<number> {
	const every = duration.toMs(config.jobs.retry.every);
	return pg().transaction(async (tx) => {
		const [lock] = await tx.execute<{ locked: boolean }>(
			sql`SELECT pg_try_advisory_xact_lock(${enum$lock.keys.RETRY_CRON}) AS locked`,
		);
		if (!lock?.locked) return 0;

		const due = await tx
			.select()
			.from(notifications)
			.where(
				and(
					eq(notifications.status, 'pending'),
					lt(notifications.updated_at, new Date(Date.now() - every)),
				),
			)
			.orderBy(asc(notifications.updated_at))
			.limit(BATCH);

		for (const row of due) {
			await service$notification.send(
				{
					id: row.id,
					channel: row.channel as NotificationChannel,
					payload: row.payload as EmailPayload,
				},
				{ source: 'cron' },
			);
		}
		if (due.length) log.info({ count: due.length }, 'retry.sweep: done');
		return due.length;
	});
}

/**
 * Run `sweep` every `config.jobs.retry.every`. A sweep still running when
 * the next tick comes is not overlapped. Returns `stop`.
 */
export function start(): () => void {
	const every = duration.toMs(config.jobs.retry.every);
	let running = false;
	const tick = async () => {
		if (running) return;
		running = true;
		try {
			await runWithContext(sweep, { requestId: 'RETRY_CRON' });
		} catch (error) {
			log.error(error, 'retry.sweep: failed');
		} finally {
			running = false;
		}
	};
	const timer = setInterval(tick, every);
	return () => clearInterval(timer);
}

export const job$retry = { sweep, start };
