import { config } from '@config';
import { pg } from '@connections';
import { notifications } from '@db/schema';
import { enum$lock } from '@enums/lock.enum';
import { and, asc, eq, inArray, lt, sql } from '@rniverse/connectors/drizzle';
import { runWithContext } from '@rniverse/utils/context';
import { duration } from '@rniverse/utils/duration';
import { sleep } from '@rniverse/utils/generic';
import { log } from '@rniverse/utils/logger';
import { t } from '@rniverse/utils/valibot';
import { schema$notification } from '@schema/api/notification.schema';
import { service$notification } from '@services';
import { store } from '@services/notification/orchestrator';

// Retry sweep (spec §7, RETRY_CRON). Pending rows — a failed attempt with
// attempts left, a transient failure, or the fallback row written when Kafka
// was down — are sent again here.

/** Rows per sweep. */
const BATCH = 100;

type Row = typeof notifications.$inferSelect;

/**
 * Claim up to BATCH due rows in one short transaction: the advisory lock
 * keeps two instances from sweeping at once, `FOR UPDATE SKIP LOCKED` skips
 * rows another transaction holds, and bumping `updated_at` takes the claimed
 * rows out of the next interval's sweep — so nothing else picks them up while
 * they are being sent, after the transaction has ended. Due = pending and
 * untouched for a full interval (by the database's clock, not ours).
 */
async function claim(everyMs: number): Promise<Row[]> {
	return pg().transaction(async (tx) => {
		const [lock] = await tx.execute<{ locked: boolean }>(
			sql`SELECT pg_try_advisory_xact_lock(${enum$lock.keys.RETRY_CRON}) AS locked`,
		);
		if (!lock?.locked) return [];
		const due = await tx
			.select()
			.from(notifications)
			.where(
				and(
					eq(notifications.status, 'pending'),
					lt(
						notifications.updated_at,
						sql`now() - make_interval(secs => ${everyMs / 1000})`,
					),
				),
			)
			.orderBy(asc(notifications.updated_at))
			.limit(BATCH)
			.for('update', { skipLocked: true });
		if (due.length) {
			await tx
				.update(notifications)
				.set({ updated_at: sql`now()` })
				.where(
					inArray(
						notifications.id,
						due.map((row) => row.id),
					),
				);
		}
		return due;
	});
}

/**
 * One row, outside any transaction. A row that can't be sent at all (an
 * unknown channel, a payload that no longer validates) is moved to
 * failed_notifications instead of coming back every sweep.
 */
async function retry(row: Row) {
	const parsed = t.safeParse(schema$notification.send, {
		channel: row.channel,
		payload: row.payload,
	});
	if (!parsed.success) {
		const reason = parsed.issues.map((issue) => issue.message).join('; ');
		await store.fail(row, { reason: `unsendable: ${reason}`, source: 'cron' });
		return { status: 'failed' as const, id: row.id };
	}
	return service$notification.send(
		{ id: row.id, ...parsed.output },
		{ source: 'cron' },
	);
}

/**
 * One sweep. Sends are paced (`config.jobs.retry.gapMs` apart) to stay under
 * the provider's rate limit, and a 429 ends the sweep early — the rest stay
 * pending for the next one. One row failing (a thrown error) never stops the
 * others. Returns how many rows were claimed.
 */
export async function sweep(): Promise<number> {
	const every = duration.toMs(config.jobs.retry.every);
	const gap = config.jobs.retry.gapMs;
	const due = await claim(every);

	let last = 0;
	let sent = 0;
	for (const row of due) {
		const wait = last + gap - Date.now();
		if (wait > 0) await sleep(wait);
		last = Date.now();
		try {
			const outcome = await retry(row);
			if (outcome.status === 'sent') sent++;
			if (outcome.rateLimited) {
				log.warn({ id: row.id }, 'retry.sweep: rate limited, stopping early');
				break;
			}
		} catch (error) {
			// Logged and left pending: the next sweep tries it again.
			log.error({ error, id: row.id }, 'retry.sweep: row failed');
		}
	}
	if (due.length) log.info({ count: due.length, sent }, 'retry.sweep: done');
	return due.length;
}

/**
 * Run `sweep` every `config.jobs.retry.every`. A sweep still running when
 * the next tick comes is not overlapped. Returns `stop`, which resolves once
 * a sweep in progress has finished — so shutdown can close connections after.
 */
export function start(): () => Promise<void> {
	const every = duration.toMs(config.jobs.retry.every);
	let running: Promise<void> | undefined;
	const tick = () => {
		if (running) return;
		running = runWithContext(sweep, { requestId: 'RETRY_CRON' })
			.then(
				() => {},
				(error) => log.error(error, 'retry.sweep: failed'),
			)
			.finally(() => {
				running = undefined;
			});
	};
	const timer = setInterval(tick, every);
	return async () => {
		clearInterval(timer);
		await running;
	};
}

export const job$retry = { sweep, start };
