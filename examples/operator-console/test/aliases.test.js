import assert from 'node:assert/strict';
import test from 'node:test';
import { identityLabel } from '../src/aliases.js';

test('display labels preserve the canonical ID and fall back when absent', () => {
  assert.equal(identityLabel('uuid-1', 'Billing Import'), 'Billing Import (uuid-1)');
  assert.equal(identityLabel('uuid-1'), 'uuid-1');
  assert.equal(identityLabel(' uuid-1 '), '" uuid-1 "');
});
