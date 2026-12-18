/**
 * SQLSTATE classes that the same input fails with every time: 22 (data
 * exception — e.g. a NUL in jsonb, invalid text) and 54 (program limit
 * exceeded — e.g. a value too large, or nested too deeply). Trying the same
 * write again can only fail again, so it is bad data, not an outage.
 */
const DETERMINISTIC = ['22', '54'];

export type PgError = { code: string; message: string };

/**
 * The Postgres error itself, also when wrapped (Drizzle's DrizzleQueryError
 * puts it in `cause`; its own message holds the query and every parameter).
 */
export function postgresError(error: unknown): PgError | undefined {
	for (let e = error, depth = 0; e && depth < 5; depth++) {
		const { code, message } = e as { code?: unknown; message?: unknown };
		if (typeof code === 'string' && /^[0-9A-Z]{5}$/.test(code)) {
			return { code, message: typeof message === 'string' ? message : '' };
		}
		e = (e as { cause?: unknown }).cause;
	}
	return undefined;
}

/** A Postgres error that the same data would hit every time (class 22/54). */
export function isDeterministic(error: unknown): boolean {
	const code = postgresError(error)?.code;
	return code !== undefined && DETERMINISTIC.includes(code.slice(0, 2));
}

/**
 * Postgres refused to store a notification before anything was sent for it
 * (class 22/54). Only thrown from the writes made before dispatch — the same
 * error after a dispatch is left as it is, since that notification may have
 * been sent and must not be recorded as never sent.
 */
export class NotStorableError extends Error {
	override readonly name = 'NotStorableError';
	readonly code: string;

	constructor(error: PgError, options?: { cause?: unknown }) {
		super(error.message, options);
		this.code = error.code;
	}
}

/** `error` as a NotStorableError when it is a class 22/54 one, else as it is. */
export function asNotStorable(error: unknown): unknown {
	const pgError = postgresError(error);
	return pgError && isDeterministic(error)
		? new NotStorableError(pgError, { cause: error })
		: error;
}
