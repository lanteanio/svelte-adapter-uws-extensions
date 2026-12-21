# URL safety (SSRF)

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

A server-side handler that fetches a user-supplied URL -- an outbound webhook, a link preview, an avatar-from-URL import -- is a classic server-side request forgery (SSRF) target. An attacker submits a URL that points back inside the trust boundary: the cloud instance-metadata endpoint (`169.254.169.254`, which hands out IAM credentials), a loopback admin panel, or an RFC1918 service. `isSafeUrl` and `checkUrl` in [`shared/safe-url.js`](../../src/shared/safe-url.js) (re-exported from `svelte-adapter-uws-extensions/safe-url`) provide a synchronous literal-host pre-filter with a zero-config strict default. Before making an outbound request, resolve DNS with `checkUrlResolved` and pin the approved addresses with `createPinnedLookup` so a hostname cannot resolve or rebind to an internal IP.

<!-- doc-code: ambient names="userWebhookUrl" -->
```js
import { isSafeUrl, checkUrlResolved, createPinnedLookup } from 'svelte-adapter-uws-extensions/safe-url';
import { lookup } from 'node:dns/promises';
import { get } from 'node:https';

// Optional synchronous pre-filter (e.g. at registration time). Inspects the
// literal URL host only -- it does NOT resolve DNS and cannot block hostnames
// that resolve to loopback, RFC1918, or cloud-metadata addresses.
if (!isSafeUrl(userWebhookUrl)) {
	throw new Error('Webhook URL is not allowed');
}

// Before making the request, resolve DNS, verify every returned address,
// and pin the approved addresses onto a fresh connection.
const resolve = (host) => lookup(host, { all: true });
const checked = await checkUrlResolved(userWebhookUrl, { resolve });
if (!checked.safe || !checked.addresses || !checked.hostname) {
	throw new Error('Webhook URL is not allowed');
}
const url = new URL(userWebhookUrl);
if (url.protocol !== 'https:') {
	throw new Error('HTTPS required');
}
const pin = createPinnedLookup(checked.addresses, { hostname: checked.hostname });
await new Promise((done, reject) => {
	get(url, { lookup: pin, agent: false }, (response) => {
		response.on('error', reject).on('end', () => done(undefined));
		response.resume();
	}).on('error', reject);
});
```

## What strict mode blocks

| Class | Range / host | `reason` |
| --- | --- | --- |
| Loopback | `127.0.0.0/8`, `::1`, `localhost`, `*.localhost`, `localhost.localdomain` | `loopback` |
| Unspecified | `0.0.0.0/8`, `::` | `unspecified` |
| Link-local IPv4 | `169.254.0.0/16` | `link-local` |
| Cloud metadata | `169.254.169.254`, `fd00:ec2::254`, `metadata`, `metadata.goog`, `metadata.google.internal`, `instance-data`, `instance-data.ec2.internal` | `metadata` |
| Shared address space | `100.64.0.0/10` | `cgnat` |
| Benchmarking | `198.18.0.0/15` | `benchmark` |
| Multicast | `224.0.0.0/4`, `ff00::/8` | `multicast` |
| Documentation | `192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24`, `2001:db8::/32` | `reserved` |
| Other reserved addresses | `192.0.0.0/24`, `240.0.0.0/4`, `100::/64`, `2001::/32` | `reserved` |
| Embedded user information | Credentials or an empty `@` in the authority | `userinfo` |
| Unknown mode | Any mode outside `strict`, `allowlist` and `off` | `invalid-mode` |
| RFC1918 | `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16` | `rfc1918` |
| IPv6 ULA | `fc00::/7` (`fc00::/8` + `fd00::/8`) | `ula` |
| IPv6 link-local | `fe80::/10` | `link-local` |
| Non-http(s) scheme | `file:`, `gopher:`, `ftp:`, `data:`, `redis:`, ... | `bad-scheme` |
| Unparseable | URL parsing fails or the hostname contains only dots | `parse-error` |

IPv4-mapped / IPv4-compatible IPv6 forms (`::ffff:a.b.c.d`, `::a.b.c.d`) are unwrapped to their embedded IPv4 and re-checked against every IPv4 rule, so `::ffff:169.254.169.254` cannot smuggle the metadata IP past an IPv4-only check.

## Obfuscation evasions it normalises

A naive validator that matches on the raw string is bypassed by the many ways an IP can be spelled. `isSafeUrl` reads the parsed `URL.hostname` and normalises every encoding before matching:

- **Decimal / octal / hex / short-form IPv4.** `http://2130706433/`, `http://0x7f000001/`, `http://0x7f.0.0.1/`, `http://0177.0.0.1/`, `http://127.1/` all classify as loopback.
- **IPv4-mapped IPv6.** `http://[::ffff:169.254.169.254]/` classifies as `metadata`.
- **Embedded credentials.** Strict and allowlist modes reject embedded user information even on a public host. A blocked host still reports its range first.
- **Trailing dot and case.** `http://LOCALHOST./` is loopback.

## `checkUrl(url, options)` -- the reason a URL was rejected

When you need to log or branch on *why*, `checkUrl` returns `{ safe, reason }` with the same checks:

<!-- doc-code: ambient names="log,userWebhookUrl" -->
```js
import { checkUrl } from 'svelte-adapter-uws-extensions/safe-url';

const result = checkUrl(userWebhookUrl);
if (!result.safe) {
	log.warn('blocked outbound URL', { reason: result.reason });
}
```

## Modes

<!-- doc-code: ambient names="isSafeUrl,url" -->
```js
// Allowlist: only these hosts pass; everything else is blocked even if public.
// The SSRF ranges still win, so an allowlist of `localhost` does NOT re-open loopback.
isSafeUrl(url, { mode: 'allowlist', allow: ['hooks.partner.com', 'api.acme.io'] });

// Off: the explicit, reviewable opt-out for a trusted environment. Returns true
// for any parseable http(s) URL -- but still enforces the http(s) scheme gate,
// because a file:// fetch is never an intended outbound HTTP call.
isSafeUrl(url, { mode: 'off' });
```

## Resolved destinations: the check names the address you connect to

The synchronous checks inspect only the literal host. For a request, pass a
resolver to `checkUrlResolved`. In strict mode it checks every address and
returns a frozen array of approved addresses and the normalized hostname.
A resolver failure yields `unresolved-host`. IP literals skip DNS. With no
resolver or in `off` mode, the result has no address snapshot.

For HTTPS, bind a fresh connection to the approved addresses. The URL still
supplies the hostname for HTTP and TLS.

<!-- doc-code: ambient names="userWebhookUrl" -->
```js
import { checkUrlResolved, createPinnedLookup } from 'svelte-adapter-uws-extensions/safe-url';
import { lookup } from 'node:dns/promises';
import { get } from 'node:https';

const resolve = (host) => lookup(host, { all: true });
const checked = await checkUrlResolved(userWebhookUrl, { resolve });
if (!checked.safe || !checked.addresses || !checked.hostname) throw new Error('blocked destination');
const url = new URL(userWebhookUrl);
if (url.protocol !== 'https:') throw new Error('HTTPS required');
const pin = createPinnedLookup(checked.addresses, { hostname: checked.hostname });
await new Promise((done, reject) => {
	get(url, { lookup: pin, agent: false }, (response) => {
		response.on('error', reject).on('end', () => done(undefined));
		response.resume();
	}).on('error', reject);
});
```

This example follows no redirects. To follow one, call
`await validateRedirectHop(url.href, location, { resolve })` first. The helper
resolves relative locations and rejects HTTPS downgrades by default. Check
`safe`, apply your own destination policy, then pin the new `addresses` and
`hostname` for the returned `url`. Keep a finite redirect limit.
