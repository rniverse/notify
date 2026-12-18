import { config } from '@config';
import { pg } from '@connections';
import { notifications } from '@db/schema';
import { enum$lock } from '@enums/lock.enum';
import { and, asc, eq, inArray, lt, sql } from '@rniverse/connectors/drizzle';
import { isShuttingDown } from '@rniverse/shared';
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

type Row = typeof notifications.$inferSelect;

/**
 * Claim up to `batch` due rows in one short transaction: the advisory lock
 * keeps two instances from claiming at once, `FOR UPDATE SKIP LOCKED` skips
 * rows another transaction holds, and setting `updated_at` to the claim's
 * time (to the millisecond, so it can be compared exactly later) takes them
 * out of other sweeps for one interval. Due = pending and untouched for a
 * full interval (by the database's clock, not ours). Oldest first.
 */
async function claim(everyMs: number, batch: number): Promise<Row[]> {
	return pg().transaction(async (tx) => {
		const [lock] = await tx.execute<{ locked: boolean }>(
			sql`SELECT pg_try_advisory_xact_lock(${enum$lock.keys.RETRY_CRON}) AS locked`,
		);
		if (!lock?.locked) return [];
		const due = await tx
			.select({ id: notifications.id })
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
			.limit(batch)
			.for('update', { skipLocked: true });
		if (!due.length) return [];
		const claimed = await tx
			.update(notifications)
			.set({ updated_at: sql`date_trunc('milliseconds', now())` })
			.where(
				inArray(
					notifications.id,
					due.map((row) => row.id),
				),
			)
			.returning();
		const order = new Map(due.map((row, i) => [row.id, i]));
		return claimed.sort(
			(a, b) => (order.get(a.id) ?? 0) - (order.get(b.id) ?? 0),
		);
	});
}

/**
 * Take one claimed row just before sending it: only if it still carries
 * this sweep's claim. A batch can take longer than an interval (a slow
 * provider), and then another instance's sweep claims the rows this one
 * hasn't reached yet — this sweep skips those instead of sending them a
 * second time. Taking bumps `updated_at` again, so the row is out of other
 * sweeps for a full interval from the start of its own send, which is
 * longer than a send can take (`RESEND_TIMEOUT_MS` < interval, see config).
 */
async function take(row: Row): Promise<boolean> {
	const taken = await pg()
		.update(notifications)
		.set({ updated_at: sql`now()` })
		.where(
			and(
				eq(notifications.id, row.id),
				eq(notifications.status, 'pending'),
				eq(notifications.updated_at, row.updated_at),
			),
		)
		.returning({ id: notifications.id });
	return taken.length > 0;
}

/**
 * Hand claimed rows that won't be sent (the job is stopping) back: their
 * `updated_at` moves back a full interval, so they are due again at once
 * for the next sweep, here or on another instance, instead of waiting out
 * the claim. Only rows still carrying this sweep's claim.
 */
async function release(left: Row[], everyMs: number): Promise<void> {
	const [first] = left;
	if (!first) return;
	// One claim gives every row the same `updated_at` (its transaction's now()).
	await pg()
		.update(notifications)
		.set({
			updated_at: sql`${notifications.updated_at} - make_interval(secs => ${everyMs / 1000})`,
		})
		.where(
			and(
				inArray(
					notifications.id,
					left.map((row) => row.id),
				),
				eq(notifications.status, 'pending'),
				eq(notifications.updated_at, first.updated_at),
			),
		);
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
	const { channel, payload } = parsed.output;
	return service$notification.send(
		{ id: row.id, channel, payload },
		{ source: 'cron' },
	);
}

/**
 * One sweep. Sends are paced (`config.jobs.retry.gapMs` apart) to stay under
 * the provider's rate limit, and a 429 ends the sweep early — the rest stay
 * claimed until the next interval. One row failing (a thrown error) never
 * stops the others. `stopping`: checked before each row; once it says so,
 * no more sends start and the rows not reached are released. Returns how
 * many rows were claimed.
 */
export async function sweep(
	options: { stopping?: () => boolean } = {},
): Promise<number> {
	const stopping = options.stopping ?? (() => false);
	const every = duration.toMs(config.jobs.retry.every);
	const { gapMs: gap, batch } = config.jobs.retry;
	if (stopping()) return 0;
	const due = await claim(every, batch);

	let last = 0;
	let sent = 0;
	let skipped = 0;
	for (const [i, row] of due.entries()) {
		const wait = last + gap - Date.now();
		if (wait > 0) await sleep(wait);
		if (stopping()) {
			await release(due.slice(i), every);
			log.info(
				{ released: due.length - i },
				'retry.sweep: stopping — unsent rows released',
			);
			break;
		}
		try {
			if (!(await take(row))) {
				skipped++; // claimed by another instance's sweep meanwhile
				continue;
			}
			last = Date.now();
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
	if (due.length) {
		log.info({ count: due.length, sent, skipped }, 'retry.sweep: done');
	}
	return due.length;
}

/**
 * Run `sweep` every `config.jobs.retry.every`. A sweep still running when
 * the next tick comes is not overlapped. Returns `stop`: no sweep starts
 * after it, the one running sends nothing more (the send in hand finishes,
 * bounded by RESEND_TIMEOUT_MS) and releases the rows it hadn't reached,
 * and `stop` resolves once it has — so shutdown can close connections after.
 * The same holds from the moment the process starts shutting down
 * (`isShuttingDown`), even before `stop` is called.
 */
export function start(
	options: { shuttingDown?: () => boolean } = {},
): () => Promise<void> {
	const shuttingDown = options.shuttingDown ?? isShuttingDown;
	const every = duration.toMs(config.jobs.retry.every);
	let stopped = false;
	const stopping = () => stopped || shuttingDown();
	let running: Promise<void> | undefined;
	const tick = () => {
		if (running || stopping()) return;
		running = runWithContext(() => sweep({ stopping }), {
			requestId: 'RETRY_CRON',
		})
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
		stopped = true;
		clearInterval(timer);
		await running;
	};
}

export const job$retry = { sweep, start };
