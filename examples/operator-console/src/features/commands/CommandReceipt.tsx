import { Fields, NotFoundHelp } from '../../components/Observations';
import { useLocale } from '../../i18n';
import type { Receipt } from './commands';

export function CommandResult({ entry }: { entry: Receipt }) {
  const { errorText, t, words } = useLocale();
  if (entry.error) return errorText(entry.error);
  const outcome = entry.data?.outcome;
  return typeof outcome === 'string' ? words(outcome) : t('Accepted');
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

export function CommandNotice({ phase, notice, recheck, dismiss }: {
  phase: 'send' | 'observe' | null;
  notice: Receipt | null;
  recheck: (entry: Receipt) => Promise<void>;
  dismiss: () => void;
}) {
  const { t } = useLocale();
  if (phase) {
    return <div className="notice" role="status">
      {t(phase === 'observe' ? 'Checking the command target…' : 'Sending management command…')}
    </div>;
  }
  if (!notice) return null;
  return <div className={`notice ${notice.error ? 'warning' : ''}`} role="status">
    <div>
      <strong>{t(notice.title)}</strong> · <CommandResult entry={notice} />
      <p className="target">{notice.target === 'Global capacity' ? t('Global capacity') : notice.target}</p>
      <CommandErrorDetails entry={notice} />
      <CommandObservation entry={notice} recheck={() => { void recheck(notice); }} />
    </div>
    <button onClick={dismiss} aria-label={t('Dismiss command result')}>×</button>
  </div>;
}
