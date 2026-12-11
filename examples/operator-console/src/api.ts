import type { components } from './openapi';

export type Schema = components['schemas'];
export type Query = Record<string, string | number>;
export type MutationMethod = 'PUT' | 'POST';

export type Connection = { url: string; read_only: boolean };
export type ConnectionState = Connection | { url: null; read_only: boolean };
type ConnectionInput = Connection & { token: string };
export type CommandBody = Schema[
  | 'PauseRequest'
  | 'DrainRequest'
  | 'DisplayAliasRequest'
  | 'HoldRequest'
  | 'WeightRequest'
  | 'ProviderRateRequest'
  | 'ProviderConcurrencyRequest'
  | 'UnstartedCapacityRequest'
  | 'JobLifecycleRequest'
  | 'RetryWakeRequest'
  | 'RepairRequest'
];

export class RequestError extends Error {
  constructor(
    readonly code: string,
    readonly status?: number,
    readonly request?: string,
    readonly details?: Record<string, unknown>,
  ) {
    super(code);
  }
}

export function toRequestError(error: unknown): RequestError {
  return error instanceof RequestError ? error : new RequestError('');
}

export const segment = (value: string) => encodeURIComponent(value).replace(/[!'()*]/g,
  char => '%' + char.charCodeAt(0).toString(16).toUpperCase());

export function validIdentifier(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0 && value !== '.' && value !== '..' && !value.includes('\0')
    && new TextEncoder().encode(value).length <= 255;
}

export function query(path: string, values: Query): string {
  const params = new URLSearchParams(Object.entries(values).map(([key, value]) => [key, String(value)]));
  return path + '?' + params.toString().replaceAll('*', '%2A');
}

function isObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

async function response(path: string, method: 'GET' | MutationMethod, signal?: AbortSignal, body?: CommandBody | ConnectionInput) {
  const session = document.querySelector<HTMLMetaElement>('meta[name="console-session"]')?.content;
  if (!session) throw new RequestError('invalid_local_session');
  const headers = new Headers({ 'X-Console-Session': session });
  if (body) headers.set('Content-Type', 'application/json');
  const result = await fetch(path, {
    method, headers, body: body && JSON.stringify(body), signal, cache: 'no-store',
  });
  if (!result.ok) {
    const data: unknown = await result.json().catch((error: unknown) => {
      if (signal?.aborted) throw error;
      return null;
    });
    const code = isObject(data) && typeof data.error === 'string' ? data.error : 'management_api_error';
    const details = isObject(data) && isObject(data.details) ? data.details : undefined;
    throw new RequestError(code, result.status, `${method} ${path.startsWith('/api/') ? path.slice(4) : path}`, details);
  }
  return result;
}

async function json<T extends object>(result: Response, signal?: AbortSignal): Promise<T> {
  const data: unknown = await result.json().catch((error: unknown) => {
    if (signal?.aborted) throw error;
    return null;
  });
  if (!isObject(data)) throw new RequestError('unexpected_api_response');
  // Route callers choose the response type from the management OpenAPI contract.
  return data as T;
}

export async function readJson<T extends object>(path: string, signal?: AbortSignal): Promise<T> {
  return json<T>(await response(path, 'GET', signal), signal);
}

export async function readMetrics(path: string, signal?: AbortSignal): Promise<string> {
  return (await response(path, 'GET', signal)).text();
}

export async function sendCommand(path: string, method: MutationMethod, body: CommandBody) {
  return json<Record<string, unknown>>(await response(path, method, undefined, body));
}

export async function configureConnection(input: ConnectionInput): Promise<Connection> {
  return json<Connection>(await response('/connection', 'POST', undefined, input));
}
