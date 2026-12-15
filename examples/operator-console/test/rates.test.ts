import assert from 'node:assert/strict';
import { test } from 'node:test';
import { intervalForTarget, parseStartInterval, startRate } from '../src/features/rates/rates';

test('converts request windows to intervals and rounds toward the stricter limit', () => {
  assert.deepEqual(intervalForTarget('120', '1', 'Minutes'), { interval: '500000', rounded: false });
  assert.deepEqual(intervalForTarget('3', '1', 'Seconds'), { interval: '333334', rounded: true });
  assert.deepEqual(intervalForTarget('24', '2', 'Hours'), { interval: '300000000', rounded: false });
  assert.deepEqual(intervalForTarget('7', '1', 'Weeks'), { interval: '86400000000', rounded: false });
});

test('keeps the full decimal interval and enforces the scheduler range', () => {
  assert.deepEqual(intervalForTarget('1', '9223372036854775', 'Milliseconds'), {
    interval: '9223372036854775000', rounded: false,
  });
  assert.equal(parseStartInterval('9223372036854775807'), 9_223_372_036_854_775_807n);
  assert.equal(parseStartInterval('9223372036854775808'), null);
  assert.deepEqual(intervalForTarget('1', '9223372036854776', 'Milliseconds'), {
    error: 'This rate requires an interval longer than the scheduler supports.',
  });
  assert.deepEqual(intervalForTarget('1000', '1', 'Milliseconds'), { interval: '1', rounded: false });
  assert.deepEqual(intervalForTarget('1001', '1', 'Milliseconds'), {
    error: 'The fastest supported rate is one start per microsecond.',
  });
});

test('validates whole positive inputs and shows very slow rates above zero', () => {
  for (const input of ['0', '-1', '1.5', '1e3', '']) {
    const error = { error: 'Enter a positive whole number for requests and duration.' };
    assert.deepEqual(intervalForTarget(input, '1', 'Days'), error);
    assert.deepEqual(intervalForTarget('1', input, 'Days'), error);
  }
  assert.equal(startRate(500_000n, 'Minutes', 'en'), '120');
  assert.equal(startRate(2_000_000n, 'Seconds', 'pt-BR'), '0,5');
  assert.equal(startRate(9_223_372_036_854_775_807n, 'Seconds', 'en'), '1.084E-13');
});
