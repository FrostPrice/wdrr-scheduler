import { useRef } from 'react';
import type { Schema } from '../../api';
import { Panel, Status } from '../../components/Observations';
import type { Observation } from '../../hooks/useObservation';
import { useLocale } from '../../i18n';
import { estimateCapacity, parseInFlightLimit, parseInFlightTime, parseStartInterval, slotsForRate, timeUnits } from './rates';
import type { intervalForTarget, RatePlan, TimeUnit } from './rates';
import { RateCalculatorGuide } from './RateCalculatorGuide';
import { StartRateValues } from './StartRateEstimate';

const units = Object.keys(timeUnits) as TimeUnit[];

export function RateCalculator({ plan, setPlan, target, health, canApply }: {
  plan: RatePlan;
  setPlan: (plan: RatePlan) => void;
  target: ReturnType<typeof intervalForTarget> | null;
  health: Observation<Schema['PartitionHealth']>;
  canApply: boolean;
}) {
  const { locale, t, timestamp } = useLocale();
  const requests = useRef<HTMLInputElement>(null);
  const average = parseInFlightTime(plan.averageInFlight);
  const configuredLimit = health.data?.partition.max_in_flight.toString();
  const usingLastObservation = health.loading || Boolean(health.error);
  const capacityInput = plan.maxInFlight ?? configuredLimit ?? '';
  const slots = plan.singleQueue ? 1n : parseInFlightLimit(capacityInput);
  const interval = target?.interval ? parseStartInterval(target.interval) : null;
  const slotsNeeded = interval !== null && average !== null ? slotsForRate(interval, average) : null;
  const estimate = interval !== null && average !== null && slots !== null ? estimateCapacity(interval, average, slots) : null;
  const providerInterval = health.data ? parseStartInterval(health.data.provider_start_interval_us) : null;
  const configuredSlots = configuredLimit === undefined ? null : parseInFlightLimit(configuredLimit);
  const current = !plan.singleQueue && providerInterval !== null && average !== null && configuredSlots !== null
    ? estimateCapacity(providerInterval, average, configuredSlots) : null;

  return <div className="grid rate-planner">
    <div className="rate-plan-column">
      <Panel title={t('Request target')}>
        <div className="rate-target">
          <div className="rate-field">
            <label>{t('Requests')}
              <input ref={requests} value={plan.requests} onChange={event => setPlan({ ...plan, requests: event.currentTarget.value })}
                inputMode="numeric" placeholder="120" aria-describedby="rate-requests-help" />
            </label>
            <p className="status" id="rate-requests-help">{t('How many requests you want to start in the window.')}</p>
          </div>
          <div className="rate-field">
            <label>{t('Window length')}
              <input value={plan.duration} onChange={event => setPlan({ ...plan, duration: event.currentTarget.value })}
                inputMode="numeric" aria-describedby="rate-duration-help" />
            </label>
            <p className="status" id="rate-duration-help">{t('How much time the request target covers. Use 1 with Minutes for a one-minute window.')}</p>
          </div>
          <div className="rate-field">
            <label>{t('Time unit')}
              <select value={plan.unit} aria-describedby="rate-unit-help" onChange={event => {
                const next = units.find(unit => unit === event.currentTarget.value);
                if (next) setPlan({ ...plan, unit: next });
              }}>
                {units.map(unit => <option key={unit} value={unit}>{t(unit)}</option>)}
              </select>
            </label>
            <p className="status" id="rate-unit-help">{t('The unit for Window length, from milliseconds to weeks.')}</p>
          </div>
        </div>
        {target?.error && <p className="warning" role="status">{t(target.error)}</p>}
      </Panel>
      <Panel title={t('Capacity assumptions')}>
        <div className="rate-target">
          <div className="rate-field">
            <label>{t('Average time in flight (ms)')}
              <input value={plan.averageInFlight} inputMode="decimal" placeholder="500" aria-describedby="in-flight-time-help"
                onChange={event => setPlan({ ...plan, averageInFlight: event.currentTarget.value })} />
            </label>
            <p className="status" id="in-flight-time-help">{t('Average time from job claim until the scheduler records the outcome or releases the claim. Enter 2000 for two seconds.')}</p>
          </div>
          <div className="rate-field">
            <label>{t('Maximum in flight')}
              <input value={plan.singleQueue ? '1' : capacityInput} inputMode="numeric" disabled={plan.singleQueue}
                aria-describedby="in-flight-limit-help" onChange={event => setPlan({ ...plan, maxInFlight: event.currentTarget.value })} />
            </label>
            <p className="status" id="in-flight-limit-help">{t('How many slots can be occupied at the same time.')}</p>
          </div>
        </div>
        {plan.averageInFlight.trim() && average === null && <p className="warning" role="status">
          {t('Enter a positive time in milliseconds with up to three decimal places within the supported range.')}
        </p>}
        {!plan.singleQueue && capacityInput.trim() && slots === null && <p className="warning" role="status">
          {t('Enter an in-flight limit from 1 to 2147483647.')}
        </p>}
        <label className="toggle"><input type="checkbox" checked={plan.singleQueue}
          aria-describedby="single-queue-help" onChange={event => setPlan({ ...plan, singleQueue: event.currentTarget.checked })} />{t('Plan for one user queue')}</label>
        <p className="status" id="single-queue-help">{t('Uses one slot for a single user queue within a provider partition.')}</p>
        {!plan.singleQueue && configuredLimit !== undefined && (
          plan.maxInFlight === undefined ? <p className="status">{t(usingLastObservation
            ? 'Using the watched partition’s last observed in-flight limit.'
            : 'Using the watched partition’s in-flight limit.')}</p>
            : <button type="button" onClick={() => setPlan({ ...plan, maxInFlight: undefined })}>{t('Use partition limit')}</button>
        )}
        <Status result={health} />
      </Panel>
    </div>
    <div className="rate-plan-column">
      <Panel title={t('Calculated rate')}>
        {interval === null ? <p className="empty">{t('Enter a request count and window length to calculate a rate.')}</p> : <>
          <dl className="rate-interval">
            <dt>{t('Start interval (µs)')}</dt><dd>{interval.toLocaleString(locale)}</dd>
          </dl>
          <StartRateValues interval={interval} />
          {target?.rounded && <p className="status">{t('Rounded up to keep the configured rate at or below your target.')}</p>}
          {canApply && <p className="status">{t('Open a provider or user rate command and select Use calculated interval to fill the rate field.')}</p>}
        </>}
      </Panel>
      <Panel title={t('Estimated throughput')}>
        {slotsNeeded !== null && <dl className="rate-interval">
          <dt>{t('Slots needed at the calculated rate')}</dt><dd>{slotsNeeded.toLocaleString(locale)}</dd>
        </dl>}
        {estimate === null ? <p className="empty">{t(slotsNeeded === null
          ? 'Enter a valid request target and average time in flight.' : 'Enter an in-flight limit to estimate throughput.')}</p> : <>
          <StartRateValues interval={estimate.interval} starts={estimate.starts} />
          {estimate.capacityLimited && <p className="warning">{t('The in-flight limit is too low to sustain the calculated rate.')}</p>}
          <p className="status">{t('This steady-state estimate assumes eligible work and your average time in flight.')}</p>
        </>}
      </Panel>
      {current && <Panel title={t(usingLastObservation ? 'Last observed provider estimate' : 'Current provider estimate')}>
        <StartRateValues interval={current.interval} starts={current.starts} />
        {usingLastObservation && health.fetched !== undefined && <p className="status">
          {t('Last observed at {time}', { time: timestamp(health.fetched) })}
        </p>}
        <p className="status">{t('Uses the observed start interval and in-flight limit with your average time in flight.')}</p>
      </Panel>}
    </div>
    <RateCalculatorGuide onLoadExample={example => {
      setPlan(example);
      requests.current?.focus();
    }} />
  </div>;
}
