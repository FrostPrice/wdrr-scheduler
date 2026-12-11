import assert from 'node:assert/strict';
import { test } from 'node:test';
import { query } from '../src/api';
import type { Schema } from '../src/api';

test('active queue filters preserve literal aliases in launcher-compatible query strings', () => {
  const alias = 'Batch * imports + café';
  const result = new URL(query('/api/v1/queues', { limit: 50, user_match: alias }), 'http://127.0.0.1');
  assert.match(result.search, /%2A/);
  assert.equal(result.searchParams.get('user_match'), alias);
  assert.equal(result.searchParams.get('limit'), '50');
});

test('pagination forwards wide versions and microsecond timestamps as received', () => {
  const cursor = { created_at: '1969-12-31T23:59:59.999999Z', delivery_id: 'synthetic-delivery' } satisfies
    Schema['OutboxCursor'];
  const version = '9223372036854775807' satisfies Schema['Job']['transition_version'];
  assert.equal(
    query('/deliveries', { after_transition_version: version }),
    '/deliveries?after_transition_version=9223372036854775807',
  );
  const result = new URL(query('/outbox', {
    after_created_at: cursor.created_at, after_delivery_id: cursor.delivery_id,
  }), 'http://127.0.0.1');
  assert.equal(result.searchParams.get('after_created_at'), cursor.created_at);
  assert.equal(result.searchParams.get('after_delivery_id'), cursor.delivery_id);
});
