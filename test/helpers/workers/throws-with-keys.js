export default async function handler({ attempt }) {
	if (attempt > 1) return 'retried';
	const cause = { retryKey: 'x\0', ['a\ud800']: 1, ['a\0']: 2, ['a\ufffd']: 3 };
	throw Object.assign(new Error('worker\0', { cause }), { code: 'X\0' });
}
