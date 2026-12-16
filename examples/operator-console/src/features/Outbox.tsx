import { query } from '../api';
import type { Schema } from '../api';
import { Fields, Panel, Status } from '../components/Observations';
import { Paged } from '../components/Paged';
import { useObservation } from '../hooks/useObservation';
import { useLocale } from '../i18n';
import { Deliveries } from './Deliveries';

export function Outbox({ revision }: { revision: number }) {
  const { t } = useLocale();
  const health = useObservation<Schema['OutboxHealth']>(query('/api/v1/outbox/health', { limit: 100 }), revision);
  const data = health.data;
  return <div className="grid">
    <Panel title={t('Outbox health')} wide>
      {data && <Fields data={{
        sample: `${data.sampled_count} / ${data.sample_limit} · ${data.complete ? t('Complete') : t('Partial')}`,
        ready_to_claim: data.ready_to_claim, not_yet_eligible: data.not_yet_eligible,
        claimed: data.claimed, generation_exhausted: data.generation_exhausted,
        oldest_created_at: data.oldest_created_at, observed_at: data.observed_at,
      }} />}
      <Status result={health} />
    </Panel>
    <Panel title={t('Unpublished deliveries')} wide>
      <Paged<Schema['OutboxBacklog']> path="/api/v1/outbox/unpublished" revision={revision} nextCursor={page =>
        page.next_after && { after_created_at: page.next_after.created_at, after_delivery_id: page.next_after.delivery_id }
      }>{page => <Deliveries deliveries={page.deliveries} />}</Paged>
    </Panel>
  </div>;
}
