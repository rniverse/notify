import { createHash } from 'node:crypto';

// Postgres advisory-lock keys for cron jobs that must run at most once
// across all instances (spec.md §7). Advisory locks are database-wide, so a
// key must not collide with another app's on the same database: each key is
// derived from a namespaced name (the first 8 bytes of sha256("notify:<name>")
// as a signed bigint) — stable across deploys and list reordering, and not a
// small number like 1 or 2 that every other app's first lock also uses.
const list = [
	['RETRY_CRON', 'Sweeps pending notifications for retry'],
	['METRICS_CRON', 'Sends the nightly failure report'],
] as const;

export type LockKey = (typeof list)[number][0];

/** The advisory-lock key for `name` in the `notify` namespace. */
export function lockKey(name: string): bigint {
	const digest = createHash('sha256').update(`notify:${name}`).digest();
	return digest.readBigInt64BE(0);
}

const keys = Object.fromEntries(list.map(([k]) => [k, lockKey(k)])) as Record<
	LockKey,
	bigint
>;

export const enum$lock = { keys };
