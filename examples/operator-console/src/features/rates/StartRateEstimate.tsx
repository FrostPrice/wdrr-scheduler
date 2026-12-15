import { useLocale } from '../../i18n';
import { parseStartInterval, startRate } from './rates';

const estimateUnits = [
  ['Seconds', 'Starts per second'],
  ['Minutes', 'Starts per minute'],
  ['Hours', 'Starts per hour'],
] as const;

export function StartRateValues({ interval, starts }: { interval: bigint; starts?: bigint }) {
  const { locale, t } = useLocale();
  return <dl className="rate-values">{estimateUnits.map(([unit, label]) => <div key={unit}>
    <dt>{t(label)}</dt><dd>{startRate(interval, unit, locale, starts)}</dd>
  </div>)}</dl>;
}

export function StartRateEstimate({ interval, providerInterval, title = 'Estimated start-rate ceiling', note }: {
  interval: string;
  providerInterval?: string;
  title?: string;
  note?: string;
}) {
  const { t } = useLocale();
  const startInterval = parseStartInterval(interval);
  const provider = providerInterval === undefined ? startInterval : parseStartInterval(providerInterval);
  if (startInterval === null || provider === null) return null;
  const limitingInterval = provider > startInterval ? provider : startInterval;

  return <div className="rate-estimate">
    <h3>{t(title)}</h3>
    <StartRateValues interval={limitingInterval} />
    {note && <p className="status">{t(note)}</p>}
  </div>;
}
