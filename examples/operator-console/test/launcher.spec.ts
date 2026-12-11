import { once } from 'node:events';
import { createServer } from 'node:http';
import { expect, startLauncher, test } from './console-fixture';

test('uses the configured mount, validates local requests, and contains upstream responses', async ({ request }) => {
  const received: { path?: string; credential?: string }[] = [];
  const upstream = createServer((req, res) => {
    received.push({ path: req.url, credential: req.headers.authorization });
    res.setHeader('Content-Type', 'application/json');
    if (req.url?.endsWith('/health')) {
      res.writeHead(307, { Location: '/mount/redirect' });
      res.end();
    } else if (req.url?.endsWith('/unstarted-capacity')) {
      res.writeHead(409);
      res.end(JSON.stringify({ error: {
        code: 'exceeds_provider_concurrency', message: 'Synthetic upstream detail',
        details: { maximum: 2, unrelated: 'Synthetic upstream detail' },
      } }));
    } else if (req.url?.includes('user_match=oversized')) {
      res.end(Buffer.alloc(1024 * 1024 + 1, ' '));
    } else {
      res.end('{}');
    }
  }).listen(0, '127.0.0.1');
  await once(upstream, 'listening');
  const address = upstream.address();
  if (!address || typeof address === 'string') throw new Error('Expected a loopback TCP listener');
  const mount = `http://127.0.0.1:${address.port}/mount`;
  const launcher = startLauncher(mount);
  try {
    const origin = await launcher.url();
    const html = await request.get(origin);
    const markup = await html.text();
    expect(markup).not.toContain('synthetic-console-operator');
    expect(html.headers()['content-security-policy']).toContain("connect-src 'self'");
    const session = markup.match(/name="console-session" content="([a-f0-9]{64})"/)?.[1];
    expect(session).toBeTruthy();
    const headers = { 'X-Console-Session': session ?? '' };
    const partition = origin + '/api/v1/partitions/sample/tenant/provider';
    const encodedQuery = 'limit=1&user_match=Batch+%2A+imports';

    expect((await request.get(partition + '/queues')).status()).toBe(403);
    expect((await request.get(partition + '/queues', { headers: { ...headers, Origin: mount } })).status()).toBe(403);
    expect((await request.get(partition + '/queues?limit=1&limit=2', { headers })).status()).toBe(400);
    expect((await request.get(partition + '/unlisted', { headers })).status()).toBe(404);
    expect(received).toHaveLength(0);

    const connection = await request.get(origin + '/connection', { headers });
    expect(await connection.json()).toEqual({ url: mount, read_only: false });
    expect((await request.get(partition + '/queues?' + encodedQuery, { headers })).status()).toBe(200);
    expect(received[0]).toEqual({
      path: '/mount/v1/partitions/sample/tenant/provider/queues?' + encodedQuery,
      credential: 'Bearer synthetic-console-operator',
    });

    const redirected = await request.get(partition + '/health', { headers });
    expect(redirected.status()).toBe(502);
    expect(received).toHaveLength(2);

    const oversized = await request.get(partition + '/queues?user_match=oversized', { headers });
    expect(oversized.status()).toBe(502);
    expect(await oversized.json()).toEqual({ error: 'unexpected_api_response' });

    const command = { max_unstarted: 3, reason: 'Synthetic capacity change' };
    expect((await request.put(partition + '/unstarted-capacity', { headers, data: command })).status()).toBe(403);
    const writeHeaders = { ...headers, Origin: origin };
    expect((await request.put(partition + '/unstarted-capacity', {
      headers: writeHeaders, data: { ...command, unexpected: true },
    })).status()).toBe(400);
    expect(received).toHaveLength(3);
    const conflict = await request.put(partition + '/unstarted-capacity', { headers: writeHeaders, data: command });
    expect(conflict.status()).toBe(409);
    expect(await conflict.json()).toEqual({ error: 'exceeds_provider_concurrency', details: { maximum: 2 } });
  } finally {
    await launcher.stop();
    await new Promise<void>(resolve => upstream.close(() => resolve()));
  }
});

test('installs one authorized setup without probing upstream and enforces the startup mode', async ({ request }) => {
  const launcher = startLauncher(undefined, true);
  try {
    const origin = await launcher.url();
    const markup = await (await request.get(origin)).text();
    const session = markup.match(/name="console-session" content="([a-f0-9]{64})"/)?.[1];
    expect(session).toBeTruthy();
    const local = { 'X-Console-Session': session ?? '' };
    const setup = origin + '/connection';
    const partition = origin + '/api/v1/partitions/sample/tenant/provider';
    const candidate = { url: 'http://127.0.0.1:1/management/', token: 'synthetic-setup-token', read_only: false };

    expect(await (await request.get(setup, { headers: local })).json()).toEqual({ url: null, read_only: true });
    expect((await request.get(partition + '/health', { headers: local })).status()).toBe(409);
    expect((await request.post(setup, { headers: local, data: candidate })).status()).toBe(403);
    expect((await request.post(setup, { headers: { ...local, Origin: 'https://example.invalid' }, data: candidate })).status()).toBe(403);
    expect((await request.post(setup, { headers: { Origin: origin }, data: candidate })).status()).toBe(403);

    const headers = { ...local, Origin: origin };
    const attempts = await Promise.all([
      request.post(setup, { headers, data: candidate }),
      request.post(setup, { headers, data: { ...candidate, url: 'http://127.0.0.1:2/other' } }),
    ]);
    expect(attempts.map(result => result.status()).sort()).toEqual([200, 409]);
    const accepted = await attempts.find(result => result.ok())?.json();
    expect(accepted).toEqual({
      url: attempts[0].ok() ? 'http://127.0.0.1:1/management' : 'http://127.0.0.1:2/other',
      read_only: true,
    });

    expect((await request.post(setup, { headers, data: candidate })).status()).toBe(409);
    expect(await (await request.get(setup, { headers: local })).json()).toEqual(accepted);
    const denied = await request.put(partition + '/pause', {
      headers, data: { paused: true, reason: 'Synthetic read-only check' },
    });
    expect(denied.status()).toBe(403);
    expect(await denied.json()).toEqual({ error: 'console_write_disabled' });
  } finally {
    await launcher.stop();
  }
});
