import { useState } from 'react';
import { validIdentifier, type Schema } from '../../api';
import { Paged } from '../../components/Paged';
import { Table } from '../../components/Table';
import { useLocale } from '../../i18n';
import { identityLabel } from './aliases';

export function ActiveQueues({ path, revision, openQueue, selected }: {
  path: string; revision: number; openQueue: (user: string, button: HTMLButtonElement) => void; selected?: string;
}) {
  const { t, words } = useLocale();
  const [filter, setFilter] = useState('');
  return <>
    <form className="lookup" onSubmit={event => {
      event.preventDefault();
      const value = new FormData(event.currentTarget).get('user_match');
      if (typeof value === 'string' && !value.includes('\0') && new TextEncoder().encode(value).length <= 255) {
        setFilter(value);
      } else {
        const input = event.currentTarget.querySelector<HTMLInputElement>('input[name=user_match]');
        input?.setCustomValidity(t('Use identifiers of at most 255 UTF-8 bytes.'));
        input?.reportValidity();
      }
    }}>
      <label>{t('Filter active queues')}<input name="user_match" maxLength={255}
        placeholder={t('Exact ID or alias')} onChange={event => event.target.setCustomValidity('')} /></label>
      <button>{t('Filter')}</button>
      {filter && <button type="reset" onClick={() => setFilter('')}>{t('Clear')}</button>}
    </form>
    <Paged<Schema['ActiveQueues']> key={filter} path={`${path}/queues`} filters={filter ? { user_match: filter } : {}}
      revision={revision} nextCursor={data =>
    data.next_after_ring_position ? { after_ring_position: data.next_after_ring_position } : null
  }>{data => <Table label={t('Active queues')} selected={selected} rows={data.queues} rowKey={row => row.effective_user} empty={t('No active queues on this page.')}
    columns={[
      [t('Effective user'), row => <button className="link identifier" aria-current={selected === row.effective_user ? 'true' : undefined}
        disabled={!validIdentifier(row.effective_user)}
        onClick={event => openQueue(row.effective_user, event.currentTarget)}>
        {identityLabel(row.effective_user, row.display_alias)}
      </button>],
      [t('Queue hold'), row => <span className={`badge ${row.held ? 'amber' : ''}`}>{row.held ? t('Held') : t('Not held')}</span>],
      [t('Pending'), row => row.pending_count],
      [t('Weight'), row => row.weight],
      [t('Deficit'), row => row.deficit],
      [t('Head state'), row => row.head ? words(row.head.state) : '—'],
    ]} />}</Paged>
  </>;
}
