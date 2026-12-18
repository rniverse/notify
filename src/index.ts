import { createAPI } from '@api';
import { config } from '@config';
import { connections, kafka } from '@connections';
import { consumers } from '@consumers';
import { BOOTSTRAP_ERRORS } from '@enums/errors.enum';
import { job$retry } from '@jobs/retry.job';
import { isShuttingDown } from '@rniverse/shared';
import { boot, createApp, listen } from '@rniverse/shared/elysia';

export const init = async () => {
	// Before init() so the consumer's `connect` listener is there when it
	// connects (a late one would still run once — this just keeps it obvious).
	consumers.attach();
	await connections().init();

	const api = createAPI();
	return createApp({ api, errors: BOOTSTRAP_ERRORS });
};

export { listen };

// Only bootstrap a real server when run directly (`bun run src/index.ts`).
// When imported (e.g. from tests) this block is skipped — callers use
// `init()` to get the app and drive it with `app.handle()`.
// The retry job starts only here, not in init(), so tests drive `sweep()`
// themselves instead of racing a timer.
if (import.meta.main) {
	let stopRetry: (() => Promise<void>) | undefined;
	const start = async () => {
		const app = await init();
		// A signal during init(): don't start a job the shutdown must then stop.
		if (!isShuttingDown()) stopRetry = job$retry.start();
		return app;
	};
	boot(start, config.server, async () => {
		// Nothing may still be using Postgres when it closes: let a sweep in
		// progress finish, stop consuming (kafkajs waits for the message in
		// hand), wait for any handler still running, then close everything.
		// (Stopping the HTTP server first is the shared bootstrap's part.)
		await stopRetry?.();
		await kafka.close();
		await consumers.drain();
		await connections().close();
	});
}
