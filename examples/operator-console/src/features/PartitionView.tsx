import { query } from '../api';
import type { Schema } from '../api';
import { Details, Fields, Panel, Status } from '../components/Observations';
import { useObservation } from '../hooks/useObservation';
import type { Observation } from '../hooks/useObservation';
import { useLocale } from '../i18n';
import { Action, aliasField, aliasNote, decimal, needsFresh, numeric } from './commands/CommandAction';
import { readback } from './commands/commands';
import type { CommandOptions, ScopedControls } from './commands/commands';
import { ActiveQueues } from './queues/ActiveQueues';
import { StartRateEstimate } from './rates/StartRateEstimate';

function partitionState(data: Schema['PartitionHealth']) {
  return {
    display_alias: data.partition.display_alias,
    mode: data.partition.mode, provider_start_interval_us: data.provider_start_interval_us,
    max_in_flight: data.partition.max_in_flight, max_unstarted: data.partition.max_unstarted,
  };
}

export function PartitionView({ path, target, revision, health, control, openQueue }: ScopedControls & {
  health: Observation<Schema['PartitionHealth']>;
  openQueue: (user: string) => void;
}) {
  const { t, words } = useLocale();
  const eligibility = useObservation<Schema['PartitionEligibility']>(query(`${path}/eligibility`, { limit: 100 }), revision);
  const data = health.data;
  const partition = data?.partition;
  const sample = eligibility.data;
  const action = (title: string, endpoint: string, options: CommandOptions) =>
    <Action unavailable={needsFresh(health)} {...options} {...{ control, title, target }} path={`${path}/${endpoint}`}
      verify={readback(`${path}/health`, partitionState)} />;
  return <div className="grid">
    {data && partition && <div className="stats wide">
      {[
        [t('Partition mode'), words(partition.mode), t('Coordinator {state}', { state: words(data.coordinator_status) })],
        [t('Pending jobs'), partition.pending_count, t('Limit {value}', { value: partition.max_pending })],
        [t('In flight'), partition.in_flight, t('Limit {value}', { value: partition.max_in_flight })],
        [t('Unstarted'), partition.unstarted, t('Limit {value}', { value: partition.max_unstarted })],
      ].map(([label, value, detail]) => <div className="stat" key={label}><span>{label}</span><strong>{value}</strong><small>{detail}</small></div>)}
    </div>}
    <Panel title={t('Partition health')}>
      {data && partition && <>
        <Fields data={{
          dispatch_blockers: data.dispatch_blockers.map(words),
          coordinator_owner: data.coordinator_owner,
          coordinator_expires_at: partition.coordinator_expires_at,
          provider_start_interval_us: data.provider_start_interval_us,
          next_provider_slot: data.provider_next_slot_at,
          user_rate_scope: partition.user_rate_scope,
        }} />
        <StartRateEstimate interval={data.provider_start_interval_us}
          note="All users in this partition share this ceiling. Actual starts depend on eligible demand and available capacity." />
        <Details data={data} />
      </>}
      <Status result={health} />
    </Panel>
    <Panel title={t('Dispatch eligibility')}>
      {sample && <>
        <Fields data={{
          sample: `${sample.sampled_count} / ${sample.sample_limit} · ${sample.complete ? t('Complete') : t('Partial')}`,
          eligible_in_sample: sample.eligible_count,
          oldest_sampled_eligible_readiness: sample.oldest_eligible_ready_at,
          blockers: sample.blockers.map(item => `${words(item.blocker)} (${item.count})`),
        }} />
        <p className="status">{t('Blocker counts can overlap.')}</p>
        <Details data={sample} />
      </>}
      <Status result={eligibility} />
    </Panel>
    {data && partition && control && <Panel title={t('Partition controls')} wide>
      <div className="actions">
        {action(partition.mode === 'paused' ? 'Resume partition' : 'Pause partition', 'pause', {
          values: { paused: partition.mode !== 'paused' },
          note: partition.mode === 'paused' ? 'Resuming removes the pause. Other dispatch blockers can remain.'
            : 'Pausing stops new dispatch. Existing leases remain valid.',
          unavailable: needsFresh(health) || (partition.mode === 'draining' ? 'Stop the drain before pausing.' : undefined),
        })}
        {action(partition.mode === 'draining' ? 'Stop drain' : 'Drain partition', 'drain', {
          values: { draining: partition.mode !== 'draining' },
          note: partition.mode === 'draining' ? 'Stopping the drain reopens admission.' : 'Draining stops admission while accepted work can continue.',
        })}
        {action('Edit provider alias', 'display-alias', { field: aliasField(partition.display_alias), note: aliasNote })}
        {action('Set provider rate', 'provider-rate', { field: decimal(data.provider_start_interval_us), note: 'Changes the minimum spacing between provider starts.' })}
        {action('Set concurrency', 'provider-concurrency', { field: numeric('max_in_flight', 'Maximum in flight', partition.max_in_flight), note: 'Changes the concurrency ceiling. Existing reservations remain valid.' })}
        {action('Set unstarted capacity', 'unstarted-capacity', { field: numeric('max_unstarted', 'Maximum unstarted', partition.max_unstarted), note: 'Changes the cap on reserved work that has yet to start.' })}
      </div>
    </Panel>}
    <Panel title={t('Active queues')} wide><ActiveQueues {...{ path, revision, openQueue }} /></Panel>
  </div>;
}
