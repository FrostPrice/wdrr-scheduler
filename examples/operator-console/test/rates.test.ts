import assert from 'node:assert/strict';
import { test } from 'node:test';
import { estimateCapacity, intervalForTarget, parseInFlightLimit, parseInFlightTime, parseStartInterval, slotsForRate, startRate } from '../src/features/rates/rates';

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
    const error = { error: 'Enter positive whole numbers for requests and window length.' };
    assert.deepEqual(intervalForTarget(input, '1', 'Days'), error);
    assert.deepEqual(intervalForTarget('1', input, 'Days'), error);
  }
  assert.equal(startRate(500_000n, 'Minutes', 'en'), '120');
  assert.equal(startRate(2_000_000n, 'Seconds', 'pt-BR'), '0,5');
  assert.equal(startRate(9_223_372_036_854_775_807n, 'Seconds', 'en'), '1.084E-13');
});

test('computes required slots and limits estimated starts by available concurrency', () => {
  const interval = 500_000n;
  const timeInFlight = 2_000_000n;
  assert.equal(slotsForRate(interval, timeInFlight), 4n);
  assert.equal(slotsForRate(interval, timeInFlight + 1n), 5n);
  assert.equal(slotsForRate(interval, 1n), 1n);

  const twoSlots = estimateCapacity(interval, timeInFlight, 2n);
  assert.equal(twoSlots.capacityLimited, true);
  assert.equal(startRate(twoSlots.interval, 'Minutes', 'en', twoSlots.starts), '60');
  const oneQueue = estimateCapacity(interval, timeInFlight, 1n);
  assert.equal(startRate(oneQueue.interval, 'Minutes', 'en', oneQueue.starts), '30');

  for (const slots of [4n, 5n]) {
    const enoughSlots = estimateCapacity(interval, timeInFlight, slots);
    assert.equal(enoughSlots.capacityLimited, false);
    assert.equal(startRate(enoughSlots.interval, 'Minutes', 'en', enoughSlots.starts), '120');
  }
});

test('validates planning limits and parses fractional milliseconds exactly', () => {
  assert.equal(parseInFlightTime('12.345'), 12_345n);
  assert.equal(parseInFlightTime('0,001'), 1n);
  assert.equal(parseInFlightTime('9223372036854775.807'), 9_223_372_036_854_775_807n);
  for (const input of ['0', '0.0001', '-2.5', '1e3', '9223372036854775.808']) {
    assert.equal(parseInFlightTime(input), null);
  }
  assert.equal(parseInFlightLimit('2147483647'), 2_147_483_647n);
  for (const input of ['0', '-1', '1.5', '2147483648']) {
    assert.equal(parseInFlightLimit(input), null);
  }
});
