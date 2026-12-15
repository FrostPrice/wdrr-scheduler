import { useState } from 'react';
import { useLocale } from '../../i18n';
import { intervalForTarget, timeUnits } from './rates';
import type { TimeUnit } from './rates';
import { StartRateEstimate } from './StartRateEstimate';

const units = Object.keys(timeUnits) as TimeUnit[];

export function RateCommandField({ label, initialValue, clearError }: {
  label: string;
  initialValue: string;
  clearError: () => void;
}) {
  const { locale, t } = useLocale();
  const [interval, setInterval] = useState(initialValue);
  const [requests, setRequests] = useState('');
  const [duration, setDuration] = useState('1');
  const [unit, setUnit] = useState<TimeUnit>('Minutes');
  const result = requests.trim() && duration.trim() ? intervalForTarget(requests, duration, unit) : null;
  const calculated = result?.interval;

  function updateInterval(value: string) {
    setInterval(value);
    clearError();
  }

  return <div className="rate-editor">
    <label>{t(label)}
      <input name="value" required value={interval} onChange={event => updateInterval(event.currentTarget.value)}
        autoFocus pattern="[1-9][0-9]{0,18}" inputMode="numeric" />
    </label>
    <StartRateEstimate interval={interval} title="Start-rate preview" />
    <details onKeyDown={event => {
      if (event.key === 'Enter' && event.target instanceof HTMLInputElement) event.preventDefault();
    }}>
      <summary>{t('Rate calculator')}</summary>
      <div className="rate-calculator">
        <div className="rate-target">
          <label>{t('Requests')}
            <input value={requests} onChange={event => setRequests(event.currentTarget.value)} inputMode="numeric" />
          </label>
          <label>{t('Duration')}
            <input value={duration} onChange={event => setDuration(event.currentTarget.value)} inputMode="numeric" />
          </label>
          <label>{t('Time unit')}
            <select value={unit} onChange={event => {
              const next = units.find(unit => unit === event.currentTarget.value);
              if (next) setUnit(next);
            }}>
              {units.map(unit => <option key={unit} value={unit}>{t(unit)}</option>)}
            </select>
          </label>
        </div>
        <div role="status">
          {calculated && <p>{t('Calculated interval {value} µs', { value: BigInt(calculated).toLocaleString(locale) })}</p>}
          {result?.rounded && <p className="status">{t('Rounded up to keep the configured rate at or below your target.')}</p>}
          {result?.error && <p className="warning">{t(result.error)}</p>}
        </div>
        <button type="button" disabled={!calculated} onClick={() => {
          if (calculated) updateInterval(calculated);
        }}>{t('Use interval')}</button>
      </div>
    </details>
  </div>;
}
