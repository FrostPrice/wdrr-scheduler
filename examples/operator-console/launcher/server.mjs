import { randomBytes } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { createServer, request as httpRequest } from 'node:http';
import { request as httpsRequest } from 'node:https';
import { loadContract, publicError, resolveRoute, validCommand } from './contract.mjs';
import { managementUrl, validToken } from './connection.mjs';

const loopback = '127.0.0.1';
const maxBody = 4096;
const maxResponse = 1024 * 1024;
const timeoutMs = 8000;
const utf8 = new TextDecoder('utf-8', { fatal: true });
const assetFiles = new Map([
  ['/', ['index.html', 'text/html']],
  ['/console.css', ['console.css', 'text/css']],
  ['/console.js', ['console.js', 'text/javascript']],
]);

function reply(response, status, mime, data) {
  response.writeHead(status, {
    'Content-Type': `${mime}; charset=utf-8`,
    'Content-Length': Buffer.byteLength(data),
    'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff',
    'Referrer-Policy': 'no-referrer',
    'Content-Security-Policy': "default-src 'none'; script-src 'self'; style-src 'self'; "
      + "connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
  });
  response.end(data);
}

function json(response, status, body) {
  reply(response, status, 'application/json', JSON.stringify(body));
}

function reject(response, status, code) {
  json(response, status, { error: code });
}

async function readBounded(stream, limit) {
  const chunks = [];
  let bytes = 0;
  for await (const chunk of stream) {
    bytes += chunk.length;
    if (bytes > limit) return null;
    chunks.push(chunk);
  }
  return Buffer.concat(chunks, bytes);
}

async function readJsonBody(request) {
  const length = request.headersDistinct['content-length'];
  if (length?.length !== 1 || request.headersDistinct['transfer-encoding']) return null;
  const size = Number(length[0]);
  if (!Number.isInteger(size) || size < 1 || size > maxBody) return null;
  try {
    const data = await readBounded(request, size);
    if (data?.length !== size) return null;
    return JSON.parse(utf8.decode(data));
  } catch {
    return null;
  }
}

function requestUpstream(upstream, path, method, token, mime, body) {
  const send = upstream.protocol === 'https:' ? httpsRequest : httpRequest;
  const headers = { Accept: mime, Authorization: `Bearer ${token}` };
  if (body !== undefined) {
    headers['Content-Type'] = 'application/json';
    headers['Content-Length'] = Buffer.byteLength(body);
  }
  return new Promise((resolve, rejectRequest) => {
    const outbound = send(upstream, {
      path, method, headers, agent: false, signal: AbortSignal.timeout(timeoutMs),
    }, resolve);
    outbound.on('error', rejectRequest);
    outbound.end(body);
  });
}

async function forward(request, response, { upstream, token, contract, route, target, body }) {
  const mime = route === '/metrics' ? 'text/plain' : 'application/json';

  try {
    const result = await requestUpstream(upstream, target, request.method, token, mime, body);
    const status = result.statusCode;
    const contentType = result.headers['content-type']?.split(';', 1)[0].trim().toLowerCase();
    const success = status >= 200 && status < 300;
    const data = await readBounded(result, success ? maxResponse : maxBody);
    if (success) {
      if (!data || contentType !== mime) return reject(response, 502, 'unexpected_api_response');
      return reply(response, status, mime, data);
    }

    let error = { error: 'management_api_error' };
    if (contentType === 'application/json' && data) {
      try {
        error = publicError(JSON.parse(utf8.decode(data)), contract);
      } catch {
        // Invalid upstream error documents are reported generically.
      }
    }
    json(response, status >= 400 && status < 600 ? status : 502, error);
  } catch {
    reject(response, 502, 'management_api_unreachable');
  }
}

function createConnection(upstream, token, readOnly) {
  const basePath = upstream.pathname.replace(/\/+$/, '');
  return { upstream, token, basePath, info: { url: upstream.origin + basePath, read_only: readOnly } };
}

export async function launch(initial, forceReadOnly) {
  const session = randomBytes(32).toString('hex');
  const assets = new Map();
  for (const [route, [filename, mime]] of assetFiles) {
    let data;
    try {
      data = readFileSync(new URL(`../dist/${filename}`, import.meta.url));
    } catch {
      throw new Error('Build the console first with npm ci and npm run build in examples/operator-console');
    }
    assets.set(route, { mime, data: route === '/' ? data.toString('utf8').replace('SESSION_KEY', session) : data });
  }
  const contract = loadContract();
  let connection = initial ? createConnection(initial.upstream, initial.token, forceReadOnly) : null;
  const options = { requestTimeout: timeoutMs, headersTimeout: timeoutMs, connectionsCheckingInterval: 1000 };
  const server = createServer(options, (request, response) => {
    handle(request, response).catch(() => {
      if (!response.headersSent) reject(response, 500, 'console_error');
      else response.destroy();
    });
  });

  let host;
  let origin;
  async function setup(request, response) {
    if (connection) return reject(response, 409, 'console_already_configured');
    const contentType = request.headers['content-type']?.split(';', 1)[0].trim().toLowerCase();
    if (contentType !== 'application/json') return reject(response, 400, 'invalid_console_setup');

    const input = await readJsonBody(request);
    // Another tab may have finished setup while this request was reading its body.
    if (connection) return reject(response, 409, 'console_already_configured');
    if (!input || !Object.hasOwn(input, 'url') || !Object.hasOwn(input, 'token')
      || typeof input.read_only !== 'boolean' || Object.keys(input).length !== 3) {
      return reject(response, 400, 'invalid_console_setup');
    }
    let upstream;
    try {
      upstream = managementUrl(input.url);
    } catch {
      return reject(response, 400, 'invalid_management_url');
    }
    if (!validToken(input.token)) return reject(response, 400, 'invalid_management_token');

    connection = createConnection(upstream, input.token, forceReadOnly || input.read_only);
    return json(response, 200, connection.info);
  }

  async function handle(request, response) {
    const { method, url, headersDistinct: headers } = request;
    const get = method === 'GET';
    const exact = (name, value) => headers[name]?.length === 1 && headers[name][0] === value;
    if (!exact('host', host)) return reject(response, 403, get ? 'invalid_local_host' : 'invalid_local_session');
    const asset = assets.get(url);
    if (get && asset) return reply(response, 200, asset.mime, asset.data);

    if (!exact('x-console-session', session) || (headers.origin && !exact('origin', origin))) {
      return reject(response, 403, 'invalid_local_session');
    }
    if (get && url === '/connection') {
      return json(response, 200, connection?.info ?? { url: null, read_only: forceReadOnly });
    }
    if (method === 'POST' && url === '/connection') {
      if (!exact('origin', origin)) return reject(response, 403, 'invalid_local_session');
      return setup(request, response);
    }
    if (!url.startsWith('/api/')) return reject(response, 404, 'unsupported_console_route');
    if (!connection) return reject(response, 409, 'console_not_configured');
    const { upstream, token, basePath, info } = connection;

    const queryStart = url.indexOf('?');
    const route = queryStart < 0 ? url.slice(4) : url.slice(4, queryStart);
    const query = queryStart < 0 ? '' : url.slice(queryStart + 1);
    let operation;
    try {
      operation = resolveRoute(contract.routes, method, route, query);
    } catch (error) {
      if (!(error instanceof URIError)) throw error;
      return reject(response, 400, 'invalid_console_target');
    }
    if (!operation) return reject(response, 404, 'unsupported_console_route');

    let body;
    if (!get) {
      if (info.read_only || !exact('origin', origin)) return reject(response, 403, 'console_write_disabled');
      const command = await readJsonBody(request);
      if (!validCommand(command, operation.body)) return reject(response, 400, 'invalid_console_command');
      body = JSON.stringify(command);
    }
    const target = basePath + route + (query ? `?${query}` : '');
    await forward(request, response, { upstream, token, contract, route, target, body });
  }

  await new Promise((resolve, rejectListen) => {
    server.once('error', rejectListen);
    server.listen(0, loopback, () => {
      server.off('error', rejectListen);
      host = `${loopback}:${server.address().port}`;
      origin = `http://${host}`;
      resolve();
    });
  });
  return origin;
}
