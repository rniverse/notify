import { describe, expect, it, spyOn } from 'bun:test';
import { pg } from '@connections';
import { notifications } from '@db/schema';
import { sweep } from '@jobs/retry.job';
import { ulid } from '@rniverse/utils/id';
import { service$notification } from '@services';
import { email, getApp } from '../utils';

const pending = (updatedAt: Date) => {
	const { channel, payload } = email('retry-job');
	return {
		id: ulid.generate(),
		channel,
		payload,
		status: 'pending',
		max_attempts: 3,
		updated_at: updatedAt,
	};
};

describe('retry job — sweep', () => {
	it('resends pending rows that have waited a full interval, not fresh ones', async () => {
		await getApp();
		const old = pending(new Date(Date.now() - 60 * 60 * 1000));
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
});
