import { Details, Panel } from '../../components/Observations';
import { useLocale } from '../../i18n';
import { CommandErrorDetails, CommandObservation, CommandResult } from './CommandReceipt';
import type { Receipt } from './commands';

export function Activity({ entries }: { entries: Receipt[] }) {
  const { t, timestamp } = useLocale();
  return <Panel title={t('Command activity')}>
    {!entries.length && <p className="empty">{t('Commands sent from this session will appear here.')}</p>}
    <ol className="activity">{entries.map(entry => <li key={entry.id}>
      <div><strong>{t(entry.title)}</strong><time>{timestamp(entry.sentAt)}</time></div>
      <p className="target">{entry.server} · {entry.target === 'Global capacity' ? t('Global capacity') : entry.target}</p>
      <p className={entry.error ? 'warning' : 'success'}><CommandResult entry={entry} /></p>
      <p className="status">{t('Reason {reason}', { reason: entry.reason })}</p>
      <CommandErrorDetails entry={entry} />
      <CommandObservation entry={entry} />
      {entry.data && <Details data={entry.data} />}
    </li>)}</ol>
  </Panel>;
}
