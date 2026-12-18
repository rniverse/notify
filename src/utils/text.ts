/**
 * `value` made storable in Postgres `text`/`jsonb`: NUL and unpaired
 * surrogates become U+FFFD. For audit text (failure reasons, a rejected
 * message's raw body) that must be written even when the input was bad —
 * a write that fails on the very thing it records would loop forever.
 */
export function scrub(value: string): string {
	return value.replaceAll('\u0000', '\uFFFD').toWellFormed();
}

/** `scrub` applied to every string (keys included) inside a JSON value. */
export function scrubJSON(value: unknown): unknown {
	if (typeof value === 'string') return scrub(value);
	if (Array.isArray(value)) return value.map(scrubJSON);
	if (value && typeof value === 'object') {
		return Object.fromEntries(
			Object.entries(value).map(([k, v]) => [scrub(k), scrubJSON(v)]),
		);
	}
	return value;
}

/** JSON with object keys sorted — equal for equal values, whatever the key order. */
export function canonical(value: unknown): string {
	return JSON.stringify(value, (_key, v: unknown) =>
		v && typeof v === 'object' && !Array.isArray(v)
			? Object.fromEntries(
					Object.entries(v).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
				)
			: v,
	);
}
