const session = document.querySelector('meta[name="console-session"]').content;
export const segment = value => encodeURIComponent(value).replace(/[!'()*]/g,
  char => '%' + char.charCodeAt(0).toString(16).toUpperCase());

export function validIdentifier(value) {
  return Boolean(value) && value !== '.' && value !== '..' && !value.includes('\0')
    && new TextEncoder().encode(value).length <= 255;
}

export function query(path, values) {
  return path + '?' + new URLSearchParams(values).toString().replaceAll('*', '%2A');
}

export async function request(path, { method = 'GET', body, signal } = {}) {
  const headers = { 'X-Console-Session': session };
  if (body) headers['Content-Type'] = 'application/json';
  const response = await fetch(path, {
    method, headers, body: body && JSON.stringify(body), signal, cache: 'no-store',
  });
  if (response.ok && path === '/api/metrics') return response.text();
  const data = await response.json().catch(error => {
    if (error.name === 'AbortError') throw error;
    return null;
  });
  if (!response.ok) {
    const error = new Error('Management request failed');
    error.code = typeof data?.error === 'string' ? data.error : 'management_api_error';
    error.status = response.status;
    error.request = `${method} ${path.startsWith('/api/') ? path.slice(4) : path}`;
    error.details = data?.details;
    throw error;
  }
  if (!data || typeof data !== 'object' || Array.isArray(data)) {
    const error = new Error('Unexpected management response');
    error.code = 'unexpected_api_response';
    throw error;
  }
  return data;
}
