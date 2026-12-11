import { useState } from 'react';
import { readMetrics } from '../api';
import { Panel, Status } from '../components/Observations';
import { useRequest } from '../hooks/useObservation';
import { useLocale } from '../i18n';

export function Metrics({ revision }: { revision: number }) {
  const { t } = useLocale();
  const result = useRequest('/api/metrics', revision, readMetrics);
  const [filter, setFilter] = useState('');
  const lines = result.data?.split('\n').filter(line => line.toLowerCase().includes(filter.toLowerCase()));
  return <Panel title={t('Prometheus metrics')}>
    <label>{t('Filter metric lines')}<input value={filter} onChange={event => setFilter(event.target.value)} /></label>
    {lines && <pre className="metrics">{lines.some(Boolean) ? lines.join('\n') : t('No matching lines.')}</pre>}
    <Status result={result} />
  </Panel>;
}
