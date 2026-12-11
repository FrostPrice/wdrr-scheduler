import { useEffect, useRef, useState } from 'react';
import type { FormEvent, Key, ReactNode } from 'react';
import { query, readJson, toRequestError } from './api';
import type { CommandBody, Query, RequestError } from './api';
import type { Command, Receipt } from './commands';
import { useLocale } from './i18n';

export type Observation<T = unknown> = {
  loading: boolean;
  data?: T;
  error?: RequestError;
  fetched?: number;
};

export function useObservation<T extends object>(path: string | null, revision: number): Observation<T> {
  return useRequest(path, revision, readJson<T>);
}

export function useRequest<T>(
  path: string | null, revision: number, read: (path: string, signal: AbortSignal) => Promise<T>,
): Observation<T> {
  const [result, setResult] = useState<(Observation<T> & { path: string; revision: number }) | null>(null);
  useEffect(() => {
    if (!path) return;
    const controller = new AbortController();
    setResult(previous => ({
      ...(previous?.path === path ? previous : { path }), revision, loading: true,
    }));
    read(path, controller.signal).then(
      data => {
        if (!controller.signal.aborted) setResult({ path, revision, data, loading: false, fetched: Date.now() });
      },
      (error: unknown) => {
        if (!controller.signal.aborted) {
          setResult(previous => ({ ...previous, path, revision, loading: false, error: toRequestError(error) }));
        }
      },
    );
    return () => controller.abort();
  }, [path, revision, read]);
  if (!path || result?.path !== path) return { loading: Boolean(path) };
  return result.revision !== revision ? { ...result, loading: true } : result;
}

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

export function Table<Row>({ columns, rows, rowKey, empty, label, selected }: {
  columns: [label: string, render: (row: Row) => ReactNode][];
  rows: readonly Row[];
  rowKey: (row: Row) => Key;
  empty: string;
  label: string;
  selected?: Key;
}) {
  if (!rows.length) return <p className="empty">{empty}</p>;
  return <div className="table-scroll" role="region" aria-label={label} tabIndex={0}><table>
    <thead><tr>{columns.map(([label]) => <th key={label} scope="col">{label}</th>)}</tr></thead>
    <tbody>{rows.map(row => <tr key={rowKey(row)} className={selected === rowKey(row) ? 'selected-row' : undefined}>{columns.map(([label, render]) =>
      <td key={label}>{render(row)}</td>
    )}</tr>)}</tbody>
  </table></div>;
}

export function Paged<T extends object>({ path, revision, children, nextCursor, filters }: {
  path: string;
  revision: number;
  children: (data: T) => ReactNode;
  nextCursor: (data: T) => Query | null;
  filters?: Query;
}) {
  const { t } = useLocale();
  const [pages, setPages] = useState<Query[]>([{}]);
  const result = useObservation<T>(query(path, { limit: 50, ...filters, ...pages.at(-1) }), revision);
  const next = result.data && nextCursor(result.data);
  return <>
    {result.data && children(result.data)}
    <footer className="pagination">
      {pages.length > 1 && <button onClick={() => setPages([{}])}>{t('First page')}</button>}
      <button disabled={pages.length === 1} onClick={() => setPages(pages.slice(0, -1))}>{t('Previous')}</button>
      <span>{t('Page {number}', { number: pages.length })}</span>
      <button disabled={!next || result.loading || Boolean(result.error)} onClick={() => { if (next) setPages([...pages, next]); }}>{t('Next')}</button>
    </footer>
    <Status result={result} />
  </>;
}

export function CommandDialog({ command, server, close, send }: {
  command: Command;
  server: string;
  close: () => void;
  send: (command: Command, body: CommandBody) => Promise<void>;
}) {
  const { t } = useLocale();
  const ref = useRef<HTMLDialogElement>(null);
  const [error, setError] = useState('');
  useEffect(() => { ref.current?.showModal(); }, []);
  const { title, target, note, field, values } = command;
  const route = command.path.slice(4);
  const isAlias = field?.key === 'display_alias';
  const isDecimal = field?.key === 'start_interval_us';
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    const reason = data.get('reason');
    if (typeof reason !== 'string' || !reason.trim() || reason.includes('\0') || new TextEncoder().encode(reason).length > 255) {
      setError('Enter an audit reason of at most 255 UTF-8 bytes.');
      return;
    }
    let body: CommandBody = { ...values, reason };
    if (field) {
      const value = String(data.get('value') ?? '');
      if (isAlias && (value.includes('\0') || new TextEncoder().encode(value).length > 255)) {
        setError('Enter a display alias of at most 255 UTF-8 bytes.');
        return;
      }
      if (isDecimal && BigInt(value) > 9223372036854775807n) {
        setError('Enter an interval at most 9223372036854775807.');
        return;
      }
      switch (field.key) {
        case 'display_alias': body = { reason, display_alias: value || null }; break;
        case 'start_interval_us': body = { reason, start_interval_us: value }; break;
        case 'weight': body = { reason, weight: Number(value) }; break;
        case 'max_in_flight': body = { reason, max_in_flight: Number(value) }; break;
        case 'max_unstarted': body = { reason, max_unstarted: Number(value) }; break;
      }
    }
    void send(command, body);
  }
  return <dialog ref={ref} onCancel={close} aria-labelledby="command-title">
    <form onSubmit={submit}>
      <h2 id="command-title">{t(title)}</h2>
      <p className="command-target">{server} · {target === 'Global capacity' ? t('Global capacity') : target}</p>
      <p className="route">{command.method} {route}</p>
      {note && <p>{t(note)}</p>}
      {values && <Fields data={values} />}
      {field && <label>{t(field.label)}
        <input name="value" required={!isAlias} defaultValue={field.value} autoFocus
          maxLength={isAlias ? 255 : undefined}
          type={isDecimal || isAlias ? 'text' : 'number'} min={1} max={2147483647} step={1}
          pattern={isDecimal ? '[1-9][0-9]{0,18}' : undefined} inputMode={isAlias ? undefined : "numeric"} />
      </label>}
      <label>{t('Audit reason')}<input name="reason" required maxLength={255} placeholder="maintenance" autoFocus={!field} /></label>
      {error && <p className="warning" role="alert">{t(error)}</p>}
      <div className="actions"><button type="button" onClick={close}>{t('Back')}</button><button className="primary">{t('Confirm')}</button></div>
    </form>
  </dialog>;
}

export function CommandResult({ entry }: { entry: Receipt }) {
  const { errorText, t, words } = useLocale();
  if (entry.error) return errorText(entry.error);
  const outcome = entry.data?.outcome;
  return typeof outcome === 'string' ? words(outcome) : t('Accepted');
}

function NotFoundHelp({ error }: { error?: RequestError }) {
  const { t } = useLocale();
  if (error?.status !== 404) return null;
  return <div className="request-help">
    <code>{error.request}</code>
    <p>{t(error.code === 'unsupported_console_route'
      ? 'The local launcher did not match this route. See Documentation.'
      : 'Check the management profile, base URL, and target scope. See Documentation.')}</p>
  </div>;
}

export function CommandErrorDetails({ entry }: { entry: Receipt }) {
  return <>
    {entry.error?.details && <Fields data={entry.error.details} />}
    <NotFoundHelp error={entry.error} />
  </>;
}

export function CommandObservation({ entry, recheck }: { entry: Receipt; recheck?: () => void }) {
  const { t, timestamp, errorText } = useLocale();
  const result = entry.observation;
  if (!result) return null;
  const uncertain = entry.error && (!entry.error.status || entry.error.status >= 500);
  return <div className="command-observation">
    {uncertain && <p className="warning">{t('The command outcome is unknown. Review the target state before retrying.')}</p>}
    {result.error ? <p className="warning">{t('Target state could not be checked.')} {errorText(result.error)}</p> : <>
      <p className="status">{t('Target state read at {time}', { time: timestamp(result.fetched) })}</p>
      <Fields data={result.data} />
    </>}
    {recheck && (uncertain || result.error) && <button onClick={recheck}>{t('Check target again')}</button>}
  </div>;
}
