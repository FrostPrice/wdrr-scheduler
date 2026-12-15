import { Panel } from '../../components/Observations';
import { Table } from '../../components/Table';
import { useLocale } from '../../i18n';
import type { RatePlan } from './rates';

const workedExample: RatePlan = {
  requests: '120', duration: '1', unit: 'Minutes', averageInFlight: '2000', maxInFlight: '2', singleQueue: false,
};

const scenarios = [
  { target: '60 requests per hour', averageMs: 1000, slots: 1, intervalUs: 60_000_000, needed: 1, startsPerMinute: 1 },
  { target: '120 requests per minute', averageMs: 2000, slots: 1, intervalUs: 500_000, needed: 4, startsPerMinute: 30 },
  { target: '120 requests per minute', averageMs: 2000, slots: 2, intervalUs: 500_000, needed: 4, startsPerMinute: 60 },
  { target: '120 requests per minute', averageMs: 2000, slots: 4, intervalUs: 500_000, needed: 4, startsPerMinute: 120 },
  { target: '10 requests per second', averageMs: 250, slots: 3, intervalUs: 100_000, needed: 3, startsPerMinute: 600 },
];

export function RateCalculatorGuide({ onLoadExample }: { onLoadExample: (plan: RatePlan) => void }) {
  const { locale, t } = useLocale();
  const number = (value: number) => value.toLocaleString(locale);
  return <Panel title={t('How the calculator works')} wide>
    <div className="grid rate-help">
      <dl>
        <div>
          <dt>{t('Start interval (µs)')}</dt>
          <dd>{t('Divide the request window in microseconds by the request count. Round up to a whole microsecond so the configured rate stays at or below the target.')}</dd>
        </div>
        <div>
          <dt>{t('Slots needed at the calculated rate')}</dt>
          <dd>{t('Divide the average time in flight by the start interval, using the same units. Round up to a whole slot.')}</dd>
        </div>
        <div>
          <dt>{t('Estimated throughput')}</dt>
          <dd>{t('Divide the available slots by the average time in flight. The estimate is the lower of this capacity rate and the rate allowed by the start interval.')}</dd>
        </div>
      </dl>
      <div className="rate-worked-example">
        <h3>{t('Worked example')}</h3>
        <p>{t('Plan for 120 requests per minute, with two slots and an average of two seconds in flight.')}</p>
        <ol>
          <li>{t('60,000,000 µs ÷ 120 requests = 500,000 µs between starts.')}</li>
          <li>{t('2,000,000 µs ÷ 500,000 µs = 4 slots needed.')}</li>
          <li>{t('2 slots ÷ 2 seconds = 1 start per second. The interval allows 2 starts per second, so the estimate is 60 starts per minute.')}</li>
        </ol>
        <button type="button" onClick={() => onLoadExample(workedExample)}>{t('Use example inputs')}</button>
      </div>
    </div>
    <h3>{t('Common scenarios')}</h3>
    <Table label={t('Common scenarios')} rows={scenarios} rowKey={row => `${row.target}-${row.slots}`} empty=""
      columns={[
        [t('Request target'), row => t(row.target)],
        [t('Average time in flight (ms)'), row => number(row.averageMs)],
        [t('Available slots'), row => number(row.slots)],
        [t('Start interval (µs)'), row => number(row.intervalUs)],
        [t('Slots needed'), row => number(row.needed)],
        [t('Estimated starts per minute'), row => number(row.startsPerMinute)],
      ]} />
  </Panel>;
}
