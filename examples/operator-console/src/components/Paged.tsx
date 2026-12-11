import { useState } from 'react';
import type { ReactNode } from 'react';
import { query } from '../api';
import type { Query } from '../api';
import { useObservation } from '../hooks/useObservation';
import { useLocale } from '../i18n';
import { Status } from './Observations';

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
