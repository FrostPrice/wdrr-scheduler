export const timeUnits = {
  Milliseconds: 1_000,
  Seconds: 1_000_000,
  Minutes: 60_000_000,
  Hours: 3_600_000_000,
  Days: 86_400_000_000,
  Weeks: 604_800_000_000,
} as const;

export type TimeUnit = keyof typeof timeUnits;
export type RatePlan = {
  requests: string;
  duration: string;
  unit: TimeUnit;
  averageInFlight: string;
  maxInFlight?: string;
  singleQueue: boolean;
};

const maxStartInterval = 9_223_372_036_854_775_807n;

export function parseStartInterval(value: string): bigint | null {
  if (!/^[1-9][0-9]{0,18}$/.test(value)) return null;
  const interval = BigInt(value);
  return interval <= maxStartInterval ? interval : null;
}

function positiveInteger(value: string): bigint | null {
  if (!/^[0-9]+$/.test(value)) return null;
  const integer = BigInt(value);
  return integer > 0n ? integer : null;
}

export function intervalForTarget(requests: string, window: string, unit: TimeUnit) {
  const count = positiveInteger(requests.trim());
  const duration = positiveInteger(window.trim());
  if (count === null || duration === null) return { error: 'Enter positive whole numbers for requests and window length.' } as const;

  const windowUs = duration * BigInt(timeUnits[unit]);
  if (count > windowUs) return { error: 'The fastest supported rate is one start per microsecond.' } as const;
  const interval = (windowUs + count - 1n) / count;
  if (interval > maxStartInterval) return { error: 'This rate requires an interval longer than the scheduler supports.' } as const;
  return { interval: interval.toString(), rounded: windowUs % count !== 0n } as const;
}

export function parseInFlightLimit(value: string): bigint | null {
  const limit = positiveInteger(value.trim());
  return limit !== null && limit <= 2_147_483_647n ? limit : null;
}

export function parseInFlightTime(value: string): bigint | null {
  const match = /^([0-9]+)(?:[.,]([0-9]{1,3}))?$/.exec(value.trim());
  if (!match) return null;
  const micros = BigInt(match[1]) * 1000n + BigInt((match[2] ?? '').padEnd(3, '0'));
  return micros > 0n && micros <= maxStartInterval ? micros : null;
}

export function slotsForRate(interval: bigint, timeInFlight: bigint) {
  return (timeInFlight + interval - 1n) / interval;
}

export function estimateCapacity(interval: bigint, timeInFlight: bigint, maxInFlight: bigint) {
  const capacityLimited = maxInFlight < slotsForRate(interval, timeInFlight);
  return {
    capacityLimited,
    interval: capacityLimited ? timeInFlight : interval,
    starts: capacityLimited ? maxInFlight : 1n,
  };
}

export function startRate(interval: bigint, unit: TimeUnit, locale: string, starts = 1n) {
  const rate = timeUnits[unit] * Number(starts) / Number(interval);
  return new Intl.NumberFormat(locale, {
    maximumSignificantDigits: 4,
    notation: rate < 0.001 ? 'scientific' : 'standard',
  }).format(rate);
}
