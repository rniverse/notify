import { readFileSync } from 'node:fs';
import type {
	KafkaSASLConfig,
	KafkaTLSConfig,
} from '@rniverse/connectors/kafka';
import { duration } from '@rniverse/utils/duration';
import { environment as env } from '@rniverse/utils/env';

/**
 * An integer env var within [min, max], or `fallback` when unset. A value
 * that is set but malformed or out of range throws instead of being clamped
 * or replaced, so a typo fails boot rather than silently running with
 * something else.
 */
function int(
	name: string,
	options: { min: number; max: number; fallback: number },
): number {
	const raw = env.get(name);
	if (raw === undefined) return options.fallback;
	const value = /^-?\d+$/.test(raw) ? Number(raw) : Number.NaN;
	if (
		!Number.isSafeInteger(value) ||
		value < options.min ||
		value > options.max
	) {
		throw new Error(
			`Invalid ${name}: "${raw}" — expected an integer from ${options.min} to ${options.max}`,
		);
	}
	return value;
}

/** A duration env var (see @rniverse/utils/duration), at least `minMs`. */
function every(name: string, fallback: string, minMs: number): string {
	const raw = env.get(name, fallback);
	let ms: number;
	try {
		ms = duration.toMs(raw);
	} catch (error) {
		throw new Error(`Invalid ${name}: ${(error as Error).message}`);
	}
	if (ms < minMs) {
		throw new Error(`Invalid ${name}: "${raw}" — must be at least ${minMs}ms`);
	}
	return raw;
}

// Standard Kafka security protocols — only SASL_SSL used today, others
// supported since they're cheap to keep correct (spec.md §15).
type KafkaProtocol = 'PLAINTEXT' | 'SSL' | 'SASL_PLAINTEXT' | 'SASL_SSL';
const KAFKA_PROTOCOLS: readonly KafkaProtocol[] = [
	'PLAINTEXT',
	'SSL',
	'SASL_PLAINTEXT',
	'SASL_SSL',
];
function kafkaProtocol(): KafkaProtocol {
	const raw = env.get('KAFKA_SECURITY_PROTOCOL', 'PLAINTEXT');
	const protocol = KAFKA_PROTOCOLS.find((p) => p === raw);
	if (!protocol) {
		throw new Error(`Unsupported KAFKA_SECURITY_PROTOCOL: ${raw}`);
	}
	return protocol;
}

export const config = Object.freeze({
	get environment() {
		return env.get('NODE_ENV', 'development');
	},

	// Every connection's client name (Postgres `application_name`, kafkajs
	// `clientId`) — required, the connectors have no default.
	get appName() {
		return env.required('INSTANCE_NAME');
	},

	server: {
		get port() {
			return int('PORT', { min: 1, max: 65535, fallback: 3001 });
		},
		get host() {
			return env.get('HOST', '0.0.0.0');
		},
	},

	database: {
		get url() {
			return env.required('DATABASE_URL');
		},
	},

	resend: {
		get key() {
			return env.required('RESEND_API_KEY');
		},
		get from() {
			return env.get(
				'RESEND_FROM_EMAIL',
				'no-reply@notifications.rniverse.com',
			);
		},
		/**
		 * Per-send timeout (ms). A timed-out send's outcome is unknown (Resend
		 * may still deliver it), so it stays pending and is retried later under
		 * the same idempotency key — never treated as a failure.
		 */
		get timeoutMs() {
			return int('RESEND_TIMEOUT_MS', {
				min: 1_000,
				max: 60_000,
				fallback: 10_000,
			});
		},
	},

	notification: {
		/**
		 * Attempts an async notification gets before a definite provider
		 * rejection (a 4xx) moves it to failed_notifications. Transient
		 * outcomes (timeout, 429, 5xx, network) never use one up — they are
		 * bounded by the idempotency window instead. A sync send always gets 1:
		 * its caller wants an answer now (spec §9).
		 */
		get maxAttempts() {
			return int('NOTIFICATION_MAX_ATTEMPTS', {
				min: 1,
				max: 100,
				fallback: 5,
			});
		},
	},

	// One entry per scheduled job (spec §7 lock keys: RETRY_CRON,
	// METRICS_CRON). `every`: duration string for a simple interval.
	// `cron`: cron expression for a fixed time of day.
	jobs: {
		retry: {
			/**
			 * At least RESEND_TIMEOUT_MS + 1s: a row being sent is kept out of
			 * other sweeps for one interval from the start of its send, so a
			 * send must always end inside it (else a second instance could
			 * send it again meanwhile).
			 */
			get every() {
				const raw = every('NOTIFICATION_RETRY_EVERY', '5m', 1_000);
				const minMs = config.resend.timeoutMs + 1_000;
				if (duration.toMs(raw) < minMs) {
					throw new Error(
						`Invalid NOTIFICATION_RETRY_EVERY: "${raw}" — must be at least RESEND_TIMEOUT_MS + 1s (${minMs}ms)`,
					);
				}
				return raw;
			},
			/**
			 * Most rows one sweep claims. A sweep may run past an interval
			 * (another instance then takes the rows it hasn't reached), so this
			 * mostly bounds how long one instance is busy. After a long outage
			 * the backlog drains at about this many rows per interval: raise it
			 * (or shorten the interval) if that would run past the 23h
			 * idempotency window.
			 */
			get batch() {
				return int('NOTIFICATION_RETRY_BATCH', {
					min: 1,
					max: 1_000,
					fallback: 100,
				});
			},
			/**
			 * Minimum gap between two sends in one sweep (ms). Resend allows
			 * about 2 requests/s per account by default.
			 */
			get gapMs() {
				return int('NOTIFICATION_RETRY_GAP_MS', {
					min: 0,
					max: 60_000,
					fallback: 500,
				});
			},
		},
		// Not implemented yet (spec §12 is still open) — only the config is
		// read and validated, nothing schedules it.
		metrics: {
			get cron() {
				const hour = int('NOTIFICATION_METRICS_CRON_HOUR', {
					min: 0,
					max: 23,
					fallback: 0,
				});
				return `0 ${hour} * * *`;
			},
		},
	},

	// Translates KAFKA_* env vars into KafkaConnector's config shape, not a
	// 1:1 pass-through (spec.md §15): protocol splits into ssl/sasl, mechanism
	// lowercased, CA cert read from disk rather than forwarded as a path.
	kafka: {
		// Comma-separated; KafkaConnector splits it.
		get brokers() {
			return env.required('KAFKA_BOOTSTRAP_SERVERS');
		},
		// How often a missing Kafka connection, producer or consumer is retried
		// (spec §8) — Kafka never blocks boot, this is how it comes back.
		get recoverEvery() {
			return every('KAFKA_RECOVER_EVERY', '30s', 1_000);
		},
		/**
		 * How long an async request waits for the broker to acknowledge a
		 * publish (ms) before it falls back to the pending row instead.
		 */
		get publishTimeoutMs() {
			return int('KAFKA_PUBLISH_TIMEOUT_MS', {
				min: 100,
				max: 60_000,
				fallback: 5_000,
			});
		},
		get ssl(): KafkaTLSConfig | undefined {
			const protocol = kafkaProtocol();
			if (protocol !== 'SSL' && protocol !== 'SASL_SSL') return undefined;
			const caPath = env.get('KAFKA_CA_CERTIFICATE');
			if (!caPath) return true;
			return { ca: [readFileSync(caPath, 'utf-8')] };
		},
		get sasl(): KafkaSASLConfig | undefined {
			const protocol = kafkaProtocol();
			if (protocol !== 'SASL_PLAINTEXT' && protocol !== 'SASL_SSL')
				return undefined;
			const mechanism = env.required('KAFKA_SASL_MECHANISM').toLowerCase();
			if (
				mechanism !== 'plain' &&
				mechanism !== 'scram-sha-256' &&
				mechanism !== 'scram-sha-512'
			) {
				throw new Error(`Unsupported KAFKA_SASL_MECHANISM: ${mechanism}`);
			}
			return {
				mechanism,
				username: env.required('KAFKA_SASL_USERNAME'),
				password: env.required('KAFKA_SASL_PASSWORD'),
			};
		},
		// Keyed by a stable TS property (`producers.notifier`) so callers get
		// a typo-checked reference; `name` inside is the link's name on the
		// KafkaConnector, env-driven so it can change per deployment without a code change.
		get producers() {
			return {
				notifier: {
					name: env.get('KAFKA_NOTIFICATIONS_PRODUCER_NAME', 'notifier'),
					topic: env.required('KAFKA_NOTIFICATIONS_TOPIC_NAME'),
				},
			};
		},
		get consumers() {
			return {
				notifications: {
					name: env.get('KAFKA_NOTIFICATIONS_CONSUMER_NAME', 'notifications'),
					groupId: env.get(
						'KAFKA_NOTIFICATIONS_CONSUMER_GROUP_ID',
						'notify-consumer',
					),
					topic: env.required('KAFKA_NOTIFICATIONS_TOPIC_NAME'),
				},
			};
		},
	},
});
