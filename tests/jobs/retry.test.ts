import { describe, expect, it, spyOn } from 'bun:test';
import { config } from '@config';
import { pg } from '@connections';
import { notifications } from '@db/schema';
import { enum$lock, lockKey } from '@enums/lock.enum';
import { start, sweep } from '@jobs/retry.job';
import { sql } from '@rniverse/connectors/drizzle';
import { ulid } from '@rniverse/utils/id';
import { service$notification } from '@services';
import { email, fake, getApp, rows, until } from '../utils';

const HOUR = 60 * 60 * 1000;

const pending = (updatedAt: Date, extra: { channel?: string } = {}) => {
	const { channel, payload } = email('retry-job');
	return {
		id: ulid.generate(),
		channel,
		payload,
		status: 'pending',
		max_attempts: 3,
		updated_at: updatedAt,
		...extra,
	};
};

/** Insert pending rows, oldest first, that are all due. */
async function due(count: number) {
	const list = Array.from({ length: count }, (_, i) =>
		pending(new Date(Date.now() - HOUR - (count - i) * 1000)),
	);
	await pg().insert(notifications).values(list);
	return list;
}

describe('retry job — sweep', () => {
	it('resends pending rows that have waited a full interval, not fresh ones', async () => {
		await getApp();
		const old = pending(new Date(Date.now() - HOUR));
		const fresh = pending(new Date());
		await pg().insert(notifications).values([old, fresh]);

		const send = spyOn(service$notification, 'send').mockResolvedValue({
			status: 'sent',
			id: old.id,
		});
		try {
			expect(await sweep()).toBe(1);
			expect(send).toHaveBeenCalledTimes(1);
			expect(send.mock.calls[0]?.[0].id).toBe(old.id);
			expect(send.mock.calls[0]?.[1]).toEqual({ source: 'cron' });
		} finally {
			send.mockRestore();
		}
	});

	it('paces its sends to the configured gap', async () => {
		process.env.NOTIFICATION_RETRY_GAP_MS = '250';
		try {
			await due(3);
			expect(await sweep()).toBe(3);
			const at = fake.requests.map((r) => r.at);
			expect(at).toHaveLength(3);
			for (let i = 1; i < at.length; i++) {
				expect(at[i]! - at[i - 1]!).toBeGreaterThanOrEqual(240);
			}
		} finally {
			delete process.env.NOTIFICATION_RETRY_GAP_MS;
		}
	});

	it('a 429 stops the sweep; the rest stay pending, attempts not used up', async () => {
		process.env.NOTIFICATION_RETRY_GAP_MS = '0';
		try {
			const [first, ...rest] = await due(3);
			fake.next({ status: 429, name: 'rate_limit_exceeded' });
			await sweep();
			expect(fake.requests).toHaveLength(1);
			expect((await rows.notification(first!.id))?.status).toBe('pending');
			for (const row of rest) {
				expect((await rows.notification(row.id))?.status).toBe('pending');
			}
		} finally {
			delete process.env.NOTIFICATION_RETRY_GAP_MS;
		}
	});

	it('an unsendable row (unknown channel) is failed and never blocks the rest', async () => {
		process.env.NOTIFICATION_RETRY_GAP_MS = '0';
		try {
			const bad = pending(new Date(Date.now() - 2 * HOUR), { channel: 'sms' });
			await pg().insert(notifications).values(bad);
			const [good] = await due(1);
			expect(await sweep()).toBe(2);
			expect(await rows.notification(bad.id)).toBeUndefined();
			const [audit] = await rows.failures(bad.id);
			expect(audit?.reason).toStartWith('unsendable');
			expect((await rows.notification(good!.id))?.status).toBe('sent');
		} finally {
			delete process.env.NOTIFICATION_RETRY_GAP_MS;
		}
	});

	it('one row throwing does not stop the others', async () => {
		process.env.NOTIFICATION_RETRY_GAP_MS = '0';
		const send = service$notification.send;
		let calls = 0;
		const spy = spyOn(service$notification, 'send').mockImplementation(
			(...args) =>
				calls++ === 0 ? Promise.reject(new Error('boom')) : send(...args),
		);
		try {
			const [first, second] = await due(2);
			expect(await sweep()).toBe(2);
			expect((await rows.notification(first!.id))?.status).toBe('pending');
			expect((await rows.notification(second!.id))?.status).toBe('sent');
		} finally {
			spy.mockRestore();
			delete process.env.NOTIFICATION_RETRY_GAP_MS;
		}
	});

	it('sends outside any transaction: claimed rows are bumped, no connection idles in a transaction', async () => {
		const [row] = await due(1);
		fake.next({ delayMs: 800 });
		const running = sweep();
		await until(() => fake.requests.length === 1, { ms: 5_000 });
		const open = await pg().execute<{ count: number }>(
			sql`SELECT count(*)::int AS count FROM pg_stat_activity
				WHERE application_name = ${config.appName}
					AND state LIKE 'idle in transaction%'`,
		);
		expect(open[0]?.count).toBe(0);
		// Claimed: updated_at moved to now, so no other sweep takes it meanwhile.
		const claimed = await rows.notification(row!.id);
		expect(Date.now() - claimed!.updated_at.getTime()).toBeLessThan(5_000);
		await running;
		expect((await rows.notification(row!.id))?.status).toBe('sent');
	});

	it('skips the tick when another instance holds the lock', async () => {
		await due(1);
		let release = () => {};
		const held = new Promise<void>((resolve) => {
			release = resolve;
		});
		let locked = () => {};
		const isLocked = new Promise<void>((resolve) => {
			locked = resolve;
		});
		const other = pg().transaction(async (tx) => {
			await tx.execute(
				sql`SELECT pg_advisory_xact_lock(${enum$lock.keys.RETRY_CRON})`,
			);
			locked();
			await held;
		});
		try {
			await isLocked;
			expect(await sweep()).toBe(0);
			expect(fake.requests).toHaveLength(0);
		} finally {
			release();
			await other;
		}
	});

	describe('with a database session that is not on UTC', () => {
		/** Insert one row with the database's own clock, in `zone`. */
		async function insertIn(zone: string, age: string) {
			const id = ulid.generate();
			const { channel, payload } = email('tz');
			await pg().transaction(async (tx) => {
				await tx.execute(sql.raw(`SET LOCAL TIME ZONE '${zone}'`));
				await tx.execute(
					sql`INSERT INTO notifications (id, channel, payload, created_at, updated_at)
						VALUES (${id}, ${channel}, ${JSON.stringify(payload)}::jsonb,
							now() - ${age}::interval, now() - ${age}::interval)`,
				);
			});
			return id;
		}

		it('a fresh row is not taken for an old one (behind UTC)', async () => {
			await insertIn('America/Los_Angeles', '0 seconds');
			expect(await sweep()).toBe(0);
		});

		it('an old row is not taken for a fresh one (ahead of UTC)', async () => {
			const id = await insertIn('Asia/Kolkata', '10 minutes');
			expect(await sweep()).toBe(1);
			expect((await rows.notification(id))?.status).toBe('sent');
		});
	});
});

describe('retry job — start/stop', () => {
	it('stop waits for a sweep in progress before resolving', async () => {
		process.env.NOTIFICATION_RETRY_EVERY = '1s';
		try {
			const [row] = await due(1);
			fake.next({ delayMs: 600 });
			const stop = start();
			await until(() => fake.requests.length === 1, { ms: 5_000 });
			await stop();
			// Postgres may close now: the sweep has finished its writes.
			expect((await rows.notification(row!.id))?.status).toBe('sent');
		} finally {
			delete process.env.NOTIFICATION_RETRY_EVERY;
		}
	});
});

describe('lock keys', () => {
	it('are derived from namespaced names: stable, and not the small numbers other apps use', () => {
		expect(enum$lock.keys.RETRY_CRON).toBe(lockKey('RETRY_CRON'));
		expect(enum$lock.keys.RETRY_CRON).not.toBe(enum$lock.keys.METRICS_CRON);
		for (const key of Object.values(enum$lock.keys)) {
			expect(key < -1000n || key > 1000n).toBe(true);
		}
	});
});
