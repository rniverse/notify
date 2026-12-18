// An in-process stand-in for Resend's `POST /emails`, started before anything
// imports the Resend client (bunfig.toml preloads this file first), so the
// test suite never calls the real API. It honours Idempotency-Key like Resend
// does — a repeated key replays the first answer instead of sending again, a
// key still in flight answers 409 concurrent_idempotent_requests — and it
// rejects senders on example.com (an unverified domain) with 403.
//
// Every request is recorded, so tests can assert the Idempotency-Key header
// and count sends; `fake.next(...)` scripts the next answers (a delay, a 429,
// a 5xx) for the timeout / rate-limit / outage paths.

type Sent = { from?: string; to?: string[]; subject?: string; html?: string };

export type Request = {
	key: string | null;
	body: Sent;
	at: number;
	/** What the fake answered (0 until it has). */
	status: number;
};

export type Behaviour = {
	/** Wait this long before answering. */
	delayMs?: number;
	/** Answer with this status instead (the email is then not sent). */
	status?: number;
	name?: string;
};

const requests: Request[] = [];
const script: Behaviour[] = [];
const replies = new Map<string, string>(); // idempotency key → email id
const inflight = new Set<string>();
let delivered = 0;

const error = (status: number, name: string, message: string) =>
	Response.json({ statusCode: status, name, message }, { status });

const server = Bun.serve({
	port: 0,
	async fetch(req) {
		const url = new URL(req.url);
		if (req.method !== 'POST' || url.pathname !== '/emails') {
			return error(404, 'not_found', 'not found');
		}
		const body = (await req.json()) as Sent;
		const key = req.headers.get('idempotency-key');
		const entry: Request = { key, body, at: Date.now(), status: 0 };
		requests.push(entry);
		const answer = (res: Response) => {
			entry.status = res.status;
			return res;
		};

		if (key && inflight.has(key)) {
			return answer(
				error(409, 'concurrent_idempotent_requests', 'still in flight'),
			);
		}
		if (key) inflight.add(key);
		try {
			const behaviour = script.shift() ?? {};
			if (behaviour.delayMs) await Bun.sleep(behaviour.delayMs);
			if (behaviour.status) {
				return answer(
					error(
						behaviour.status,
						behaviour.name ?? 'scripted_error',
						`scripted ${behaviour.status}`,
					),
				);
			}
			if (String(body.from ?? '').includes('@example.com')) {
				return answer(
					error(
						403,
						'validation_error',
						'The example.com domain is not verified.',
					),
				);
			}
			const seen = key ? replies.get(key) : undefined;
			if (seen) return answer(Response.json({ id: seen }));
			const id = crypto.randomUUID();
			if (key) replies.set(key, id);
			delivered++;
			return answer(Response.json({ id }));
		} finally {
			if (key) inflight.delete(key);
		}
	},
});

process.env.RESEND_BASE_URL = `http://localhost:${server.port}`;

export const fake = {
	server,
	/** Every request received, oldest first. */
	requests,
	/** Emails actually sent — a replayed idempotency key doesn't count. */
	get delivered() {
		return delivered;
	},
	/** Script the next answers, one per request, in order. */
	next(...behaviours: Behaviour[]) {
		script.push(...behaviours);
	},
	/** Resolves once every request received so far has been answered. */
	async settle() {
		while (requests.some((r) => r.status === 0)) await Bun.sleep(20);
	},
	/** Forget the script, the recorded requests and the counts. */
	reset() {
		requests.length = 0;
		script.length = 0;
		delivered = 0;
	},
};
