import { readFileSync } from 'node:fs';

const contractPath = new URL('../../../crates/wdrr-scheduler-management/openapi.json', import.meta.url);
const validSegment = /^(?:[a-zA-Z0-9._~-]|%[a-fA-F0-9]{2})+$/;
const validQuery = /^(?:[a-zA-Z0-9._~+&=-]|%[a-fA-F0-9]{2})+$/;

const isObject = value => value !== null && typeof value === 'object' && !Array.isArray(value);

function validValue(value, schema, query = false) {
  const types = [schema.type].flat();
  return types.some(type => {
    switch (type) {
      case 'null': return value === null;
      case 'boolean': return typeof value === 'boolean';
      case 'integer': {
        if (query && !/^[0-9]{1,10}$/.test(value)) return false;
        const number = query ? Number(value) : value;
        return Number.isInteger(number) && number >= schema.minimum && number <= schema.maximum;
      }
      case 'string':
        return typeof value === 'string' && value.length > 0 && value.isWellFormed()
          && !value.includes('\0') && Buffer.byteLength(value) <= (schema.maxLength ?? 255)
          && (!schema.pattern || new RegExp(`^(?:${schema.pattern})(?![\\s\\S])`).test(value));
      default: return false;
    }
  });
}

export function loadContract() {
  const contract = JSON.parse(readFileSync(contractPath, 'utf8'));
  const schemas = contract.components.schemas;
  const routes = [];
  for (const [path, methods] of Object.entries(contract.paths)) {
    for (const [method, operation] of Object.entries(methods)) {
      if (!['get', 'put', 'post'].includes(method)) continue;
      const params = new Map((operation.parameters ?? [])
        .filter(parameter => parameter.in === 'query')
        .map(parameter => [parameter.name, parameter.schema]));
      const reference = operation.requestBody?.content['application/json'].schema.$ref;
      routes.push({
        segments: path.split('/'),
        method: method.toUpperCase(),
        params,
        body: reference ? schemas[reference.split('/').at(-1)] : null,
      });
    }
  }
  return {
    routes,
    errors: new Set(schemas.ApiErrorCode.enum),
    errorFields: new Map(Object.entries(schemas.ErrorDetails.properties)),
  };
}

export function resolveRoute(routes, method, path, query) {
  if (query && !validQuery.test(query)) throw new URIError();
  const segments = path.split('/');
  for (const route of routes) {
    if (route.method !== method || route.segments.length !== segments.length) continue;
    if (!route.segments.every((part, index) => part.startsWith('{')
      ? validSegment.test(segments[index]) : part === segments[index])) continue;

    for (const [index, part] of route.segments.entries()) {
      if (!part.startsWith('{')) continue;
      const value = decodeURIComponent(segments[index]);
      if (value === '.' || value === '..' || value.includes('\0') || Buffer.byteLength(value) > 255) {
        throw new URIError();
      }
    }

    const seen = new Set();
    for (const pair of query ? query.split('&') : []) {
      const equal = pair.indexOf('=');
      if (equal < 0) throw new URIError();
      const key = decodeURIComponent(pair.slice(0, equal).replaceAll('+', ' '));
      const value = decodeURIComponent(pair.slice(equal + 1).replaceAll('+', ' '));
      if (seen.has(key) || !route.params.has(key) || !validValue(value, route.params.get(key), true)) {
        throw new URIError();
      }
      seen.add(key);
    }
    if (seen.has('after_created_at') !== seen.has('after_delivery_id')) throw new URIError();
    return route;
  }
  return null;
}

export function validCommand(value, schema) {
  return Boolean(schema && isObject(value) && Object.keys(value).length === schema.required.length
    && schema.required.every(key => Object.hasOwn(value, key) && validValue(value[key], schema.properties[key])));
}

export function publicError(payload, { errors, errorFields }) {
  const error = payload?.error;
  if (!errors.has(error?.code)) return { error: 'management_api_error' };
  const details = isObject(error.details) ? Object.fromEntries(Object.entries(error.details)
    .filter(([key, value]) => errorFields.has(key) && validValue(value, errorFields.get(key)))) : {};
  return Object.keys(details).length ? { error: error.code, details } : { error: error.code };
}
