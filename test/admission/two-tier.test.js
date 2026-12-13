// Pins the contract that the adapter's handshake-path admission and the
// extensions' message-path admission compose without overlap. The
// adapter's own upgrade-admission-wiring test covers the handshake tier
// in isolation; the shared/admission unit tests cover the message tier
// in isolation. This file is the layered case: a connection storm hits
// a server that has both tiers wired, and the test asserts that each
// tier sheds at the layer it owns.

import { describe, it, expect, afterEach } from 'vitest';
import { createAdmissionControl } from '../../src/shared/admission.js';

let uWS;
try {
	uWS = (await import('svelte-adapter-uws/internal/native')).default;
} catch {
	uWS = null;
}

const describeUWS = uWS ? describe : describe.skip;

let server;

async function attemptUpgrade(url) {
	const { WebSocket } = await import('ws');
	return await new Promise((resolve) => {
		const ws = new WebSocket(url);
		const result = { opened: false, status: null, ws: null };
		ws.on('open', () => { result.opened = true; result.ws = ws; resolve(result); });
		ws.on('unexpected-response', (_req, res) => { result.status = res.statusCode; resolve(result); });
		ws.on('error', () => {
			if (result.status === null && !result.opened) resolve(result);
		});
	});
}

function makePressureRef(initial) {
	let snapshot = initial;
	const platform = {
		get pressure() { return snapshot; }
	};
	return {
		platform,
		set(next) { snapshot = next; }
	};
}

// Keep the admitted handshakes in flight until every surplus request has
// received its response. A slow event loop cannot free a slot mid-burst.
function handshakeBurst(limit) {
	const gate = Promise.withResolvers();
	return {
		async upgrade() {
			await gate.promise;
			return {};
		},
		async run(url, count) {
			const replies = [];
			const attempts = Array.from({ length: count }, () =>
				attemptUpgrade(url).then(reply => { replies.push(reply); return reply; }));
			try {
				await expect.poll(() => replies.length, { timeout: 10_000 }).toBe(count - limit);
			} finally {
				gate.resolve();
			}
			return Promise.all(attempts);
		}
	};
}

const NO_PRESSURE = {
	active: false,
	reason: 'NONE',
	subscriberRatio: 0,
	publishRate: 0,
	memoryMB: 0
};

const MEMORY_PRESSURE = {
	active: true,
	reason: 'MEMORY',
	subscriberRatio: 0,
	publishRate: 0,
	memoryMB: 1024
};

describeUWS('two-tier admission (handshake + message)', { timeout: 30_000 }, () => {
	afterEach(async () => {
		await server?.close();
		server = null;
	});

	it('handshake tier sheds the surplus; message tier is consulted only on connections that survived', async () => {
		const ac = createAdmissionControl({
			classes: { background: ['MEMORY', 'PUBLISH_RATE', 'SUBSCRIBERS'] }
		});
		const pressure = makePressureRef(NO_PRESSURE);
		const messageDecisions = [];
		const maxConcurrent = 2;
		const handshakes = handshakeBurst(maxConcurrent);

		const { createTestServer } = await import('svelte-adapter-uws/testing');
		server = await createTestServer({
			upgradeAdmission: { maxConcurrent },
			handler: {
				upgrade: handshakes.upgrade,
				message: (ws, ctx) => {
					const accepted = ac.shouldAccept('background', pressure.platform);
					messageDecisions.push(accepted);
					const text = typeof ctx.data === 'string'
						? ctx.data
						: new TextDecoder().decode(ctx.data);
					ws.send(JSON.stringify({ echo: text, accepted }));
				}
			}
		});

		const burst = await handshakes.run(server.wsUrl, 12);

		const opened = burst.filter((r) => r.opened);
		const shed = burst.filter((r) => r.status === 503);

		expect(shed.length).toBe(burst.length - maxConcurrent);
		expect(opened.length).toBe(maxConcurrent);
		expect(opened.length + shed.length).toBe(burst.length);
		expect(messageDecisions).toHaveLength(0);

		for (const r of burst) r.ws?.close();
	});

	it('message tier sheds on accepted connections when pressure flips, independent of the handshake tier', async () => {
		const ac = createAdmissionControl({
			classes: { background: ['MEMORY', 'PUBLISH_RATE', 'SUBSCRIBERS'] }
		});
		const pressure = makePressureRef(NO_PRESSURE);

		const { createTestServer } = await import('svelte-adapter-uws/testing');
		server = await createTestServer({
			upgradeAdmission: { maxConcurrent: 16 },
			handler: {
				message: (ws, ctx) => {
					const accepted = ac.shouldAccept('background', pressure.platform);
					const text = typeof ctx.data === 'string'
						? ctx.data
						: new TextDecoder().decode(ctx.data);
					ws.send(JSON.stringify({ echo: text, accepted }));
				}
			}
		});

		const fresh = await attemptUpgrade(server.wsUrl);
		expect(fresh.opened).toBe(true);

		const replies = [];
		fresh.ws.on('message', (raw) => {
			replies.push(JSON.parse(raw.toString()));
		});

		async function ping(n, accepted) {
			const echo = JSON.stringify({ kind: 'ping', n });
			fresh.ws.send(echo);
			await expect.poll(() => replies.find(reply => reply.echo === echo), { timeout: 5000 }).toMatchObject({ accepted });
		}
		try {
			await ping(1, true);
			pressure.set(MEMORY_PRESSURE);
			await ping(2, false);
			pressure.set(NO_PRESSURE);
			await ping(3, true);
		} finally {
			fresh.ws.close();
		}
	});

	it('the two tiers are configured independently; a permissive message rule cannot rescue a handshake-shed connection', async () => {
		const ac = createAdmissionControl({
			classes: { critical: ['MEMORY'] }
		});
		const pressure = makePressureRef(NO_PRESSURE);

		const maxConcurrent = 1;
		const handshakes = handshakeBurst(maxConcurrent);
		const { createTestServer } = await import('svelte-adapter-uws/testing');
		server = await createTestServer({
			upgradeAdmission: { maxConcurrent },
			handler: {
				upgrade: handshakes.upgrade,
				message: (ws) => {
					const accepted = ac.shouldAccept('critical', pressure.platform);
					ws.send(JSON.stringify({ accepted }));
				}
			}
		});

		const burst = await handshakes.run(server.wsUrl, 6);

		const shed = burst.filter((r) => r.status === 503);
		expect(shed.length).toBe(burst.length - maxConcurrent);

		for (const r of shed) {
			expect(r.opened).toBe(false);
			expect(r.ws).toBeNull();
		}

		for (const r of burst) r.ws?.close();
	});
});
