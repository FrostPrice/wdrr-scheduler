import type { Schema } from '../api';
import { Fields } from '../components/Observations';
import { Table } from '../components/Table';
import { useLocale } from '../i18n';

export function Deliveries({ deliveries }: { deliveries: Schema['Delivery'][] }) {
  const { t, words, timestamp } = useLocale();
  return <Table label={t('Deliveries')} rows={deliveries} rowKey={row => row.id} empty={t('No deliveries on this page.')}
    columns={[
      [t('Delivery'), row => <details><summary>{row.id}</summary><Fields data={row} /></details>],
      [t('Event'), row => row.event_type],
      [t('State'), row => <span className="badge">{words(row.publication_state)}</span>],
      [t('Version'), row => row.transition_version],
      [t('Created'), row => timestamp(row.created_at)],
    ]} />;
}
