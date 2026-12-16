import { query } from '../api';
import type { Schema } from '../api';
import { Fields, Panel, Status } from '../components/Observations';
import { useObservation } from '../hooks/useObservation';
import { CommandResult } from './commands/CommandReceipt';
import { useLocale } from '../i18n';
import type { Receipt } from './commands/commands';
import type { Observation } from '../hooks/useObservation';

function CapacityMeter({ label, count, limit }: { label: string; count: string | number; limit: string | number }) {
  const { t } = useLocale();
  const max = BigInt(limit);
  const used = BigInt(count);
  const full = used >= max;
  const percent = full ? 100 : Number(used * 10000n / max) / 100;
  const description = t('{count} of {limit}', { count, limit });
  return <div className="capacity-meter">
    <div><span>{label}</span><strong>{description}</strong></div>
    <meter min="0" max="100" value={percent} aria-label={label} aria-valuetext={description} />
    {full && <small className="warning">{t('At or over limit')}</small>}
  </div>;
}

export function Dashboard({ path, revision, health, navigate, latest }: {
  path: string | null;
  revision: number;
  health: Observation<Schema['PartitionHealth']>;
  navigate: (view: 'partition' | 'outbox' | 'reconciliation' | 'activity') => void;
  latest?: Receipt;
}) {
  const { t, words, timestamp } = useLocale();
  const eligibility = useObservation<Schema['PartitionEligibility']>(path && query(`${path}/eligibility`, { limit: 100 }), revision);
  const outbox = useObservation<Schema['OutboxHealth']>(query('/api/v1/outbox/health', { limit: 100 }), revision);
  const global = useObservation<Schema['GlobalCapacityReconciliation']>(query('/api/v1/capacity/reconciliation', { limit: 100 }), revision);
  const partition = health.data?.partition;
  const sample = eligibility.data;
  const backlog = outbox.data;
  const capacity = global.data;
  const sampleDescription = (data: Schema['PartitionEligibility'] | Schema['OutboxHealth']) => `${t('{count} of {limit}', { count: data.sampled_count, limit: data.sample_limit })}
    · ${t(data.complete ? 'Complete' : 'Partial')}`;
  const open = (view: Parameters<typeof navigate>[0], label: string) => <button className="link" onClick={() => navigate(view)}>{t(label)}</button>;

  return <div className="grid">
    <Panel title={t('Partition capacity')} wide action={path && open('partition', 'Open partition')}>
      {!path && <p className="empty">{t('Select a partition to see its capacity and dispatch eligibility.')}</p>}
      {partition && health.data && <>
        <div className="dashboard-capacity">
          <CapacityMeter label={t('Pending jobs')} count={partition.pending_count} limit={partition.max_pending} />
          <CapacityMeter label={t('In flight')} count={partition.in_flight} limit={partition.max_in_flight} />
          <CapacityMeter label={t('Unstarted')} count={partition.unstarted} limit={partition.max_unstarted} />
        </div>
        <Fields data={{
          mode: words(partition.mode), coordinator_status: words(health.data.coordinator_status),
          dispatch_blockers: health.data.dispatch_blockers.map(words),
        }} />
      </>}
      <Status result={health} />
    </Panel>
    {path && <Panel title={t('Dispatch eligibility')}>
      {sample && <>
        <Fields data={{
          sample: sampleDescription(sample), eligible_in_sample: sample.eligible_count,
          blockers: sample.blockers.map(item => `${words(item.blocker)} (${item.count})`),
        }} />
        <p className="status">{t('Blocker counts can overlap.')}</p>
      </>}
      <Status result={eligibility} />
    </Panel>}
    <Panel title={t('Outbox health')} action={open('outbox', 'Open outbox')}>
      {backlog && <Fields data={{
        sample: sampleDescription(backlog), ready_to_claim: backlog.ready_to_claim,
        not_yet_eligible: backlog.not_yet_eligible, claimed: backlog.claimed,
        generation_exhausted: backlog.generation_exhausted, oldest_created_at: backlog.oldest_created_at,
      }} />}
      <Status result={outbox} />
    </Panel>
    <Panel title={t('Global capacity')} action={open('reconciliation', 'Open reconciliation')}>
      {capacity && <>
        <p className={capacity.complete && capacity.is_consistent ? 'success' : 'warning'}>
          {t(capacity.complete ? (capacity.is_consistent ? 'Consistent' : 'Drift detected') : 'Incomplete scan')}
        </p>
        <Fields data={{ stored_pending: capacity.stored_pending, observed_pending: capacity.observed_pending, limit: capacity.limit }} />
      </>}
      <Status result={global} />
    </Panel>
    <Panel title={t('Latest command')} action={open('activity', 'Open activity')}>
      {latest ? <>
        <p><strong>{t(latest.title)}</strong> · <CommandResult entry={latest} /></p>
        <p className="status">{timestamp(latest.sentAt)}</p>
      </> : <p className="empty">{t('No commands sent in this session.')}</p>}
    </Panel>
  </div>;
}
