// Preloaded by bunfig.toml for every test file, after fake-resend.ts. Opens
// connections once and clears the database and the fake before each test.
import { afterAll, beforeEach } from 'bun:test';
import { connections } from '@connections';
import { fake } from './fake-resend';
import { getApp, resetDb } from './utils';

beforeEach(async () => {
	await getApp();
	// A request a test stopped waiting for (a timeout) finishes first, so it
	// can't land in the next test's counts.
	await fake.settle();
	await resetDb();
	fake.reset();
});

// Closing Kafka while its consumer is still joining the group (a short run
// that never waited for it) takes kafkajs longer than the default 5s.
afterAll(async () => {
	await connections().close();
	fake.server.stop(true);
}, 60_000);
