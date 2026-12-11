import type { ReactNode } from 'react';
import type { RequestError } from '../api';
import type { Observation } from '../hooks/useObservation';
import { useLocale } from '../i18n';

export function Panel({ title, action, children, wide }: { title: string; action?: ReactNode; children: ReactNode; wide?: boolean }) {
  return <section className={`panel ${wide ? 'wide' : ''}`}>
    <header><h2>{title}</h2>{action}</header>{children}
  </section>;
}

export function Status({ result }: { result: Observation }) {
  const { t, timestamp, errorText } = useLocale();
  if (result.error && !result.loading) {
    return <div className="status warning" role="status">
      <p>{result.data !== undefined && `${t('Stale')} · `}{errorText(result.error)}</p>
      <NotFoundHelp error={result.error} />
    </div>;
  }
  if (result.loading) return <p className="status" role="status">{result.fetched ? t('Refreshing…') : t('Loading…')}</p>;
  if (!result.fetched) return null;
  return <p className="status">{t('Fetched {time}', { time: timestamp(result.fetched) })}</p>;
}

function display(key: string, value: unknown, format: ReturnType<typeof useLocale>): ReactNode {
  const { t, timestamp, words } = format;
  if (value == null) return '—';
  if (typeof value === 'boolean') return value ? t('Yes') : t('No');
  if (Array.isArray(value)) return value.length ? value.join(', ') : t('None');
  if (typeof value === 'object') return <Fields data={value} />;
  if (typeof value === 'string') {
    if (key.endsWith('_at') || key === 'business_deadline' || key.startsWith('next_') && key.endsWith('_slot') ||
        key === 'oldest_sampled_eligible_readiness') return timestamp(value);
    if (['state', 'mode', 'publication_state', 'user_rate_scope'].includes(key)) return words(value);
  }
  return String(value);
}

export function Fields({ data }: { data: object }) {
  const format = useLocale();
  return <dl className="fields">{Object.entries(data).map(([key, value]) =>
    <div key={key}><dt>{format.fieldName(key)}</dt><dd>{display(key, value, format)}</dd></div>
  )}</dl>;
}

export function Details({ data }: { data: object }) {
  const { t } = useLocale();
  return <details><summary>{t('Response details')}</summary><pre>{JSON.stringify(data, null, 2)}</pre></details>;
}

export function NotFoundHelp({ error }: { error?: RequestError }) {
  const { t } = useLocale();
  if (error?.status !== 404) return null;
  return <div className="request-help">
    <code>{error.request}</code>
    <p>{t(error.code === 'unsupported_console_route'
      ? 'The local launcher did not match this route. See Documentation.'
      : 'Check the management profile, base URL, and target scope. See Documentation.')}</p>
  </div>;
}
