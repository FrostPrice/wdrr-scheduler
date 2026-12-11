import { useEffect, useRef, useState } from 'react';
import { query, readMetrics, segment, validIdentifier } from './api';
import type { MutationMethod, Schema } from './api';
import { useLocale } from './i18n';
import { Details, Fields, Paged, Panel, Status, Table, useObservation, useRequest } from './components';
import { identityLabel } from './aliases';
import type { Observation } from './components';
import { readback } from './commands';
import type { Command, CommandControl, CommandField, CommandOptions } from './commands';
import type { Scope } from './scope';

type Controls = { revision: number; control: CommandControl };
type ScopedControls = Controls & { path: string; target: string };
type SelectUser = { user: string; setUser: (user: string) => void };

const decimal = (value: string): CommandField => ({ key: 'start_interval_us', label: 'Start interval (µs)', value });
const aliasField = (value?: string | null): CommandField => ({ key: 'display_alias', label: 'Display alias', value: value ?? '' });
const aliasNote = 'Leave the display alias empty to clear it.';
const numeric = (key: 'weight' | 'max_in_flight' | 'max_unstarted', label: string, value: number): CommandField => ({ key, label, value });
const fresh = (observation: Observation) => observation.data !== undefined && !observation.error && !observation.loading;
const needsFresh = (observation: Observation) => fresh(observation) ? undefined : 'Wait for a fresh observation.';

function partitionState(data: Schema['PartitionHealth']) {
  return {
    display_alias: data.partition.display_alias,
    mode: data.partition.mode, provider_start_interval_us: data.provider_start_interval_us,
    max_in_flight: data.partition.max_in_flight, max_unstarted: data.partition.max_unstarted,
  };
}

function queueState(data: Schema['QueueDispatch']) {
  return { display_alias: data.queue.display_alias, held: data.queue.held, weight: data.queue.weight, head_job: data.queue.head?.id };
}

function jobState(data: Schema['Job']) {
  return { state: data.state, cancellation_requested: data.cancellation_requested,
    ready_at: data.ready_at, is_queue_head: data.is_queue_head, transition_version: data.transition_version };
}

function Action({ control, title, path, target, method = 'PUT', values, field, note, unavailable, verify }: Omit<Command, 'method'> & {
  control: CommandControl; method?: MutationMethod;
}) {
  const { t } = useLocale();
  if (!control) return null;
  return <div className="action-choice">
    <button disabled={Boolean(unavailable)}
      onClick={() => control({ title, path, target, method, values, field, note, verify })}>{t(title)}</button>
    {unavailable && <small className="status">{t(unavailable)}</small>}
  </div>;
}

function Lookup({ label, value, select, clear }: { label: string; value: string; select: (value: string) => void; clear?: () => void }) {
  const { t } = useLocale();
  const [error, setError] = useState('');
  return <form className="lookup" onSubmit={event => {
    event.preventDefault();
    const value = new FormData(event.currentTarget).get('identifier');
    if (!validIdentifier(value)) {
      setError('Use an identifier of at most 255 UTF-8 bytes.');
      return;
    }
    setError('');
    select(value);
  }}>
    <label>{label}<input key={value} name="identifier" required maxLength={255} defaultValue={value} /></label>
    <button>{t('Inspect')}</button>
    {clear && value && <button type="button" onClick={clear}>{t('Clear')}</button>}
    {error && <p className="warning" role="alert">{t(error)}</p>}
  </form>;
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
    <Panel title={t('Active queues')} wide><Queues {...{ path, revision, openQueue }} /></Panel>
  </div>;
}

function Queues({ path, revision, openQueue, selected }: {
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

export function QueueView({ path, target, displayTarget, user, setUser, job, setJob, revision, control }: ScopedControls & SelectUser & {
  displayTarget: string; job: string; setJob: (job: string) => void;
}) {
  const { t, words } = useLocale();
  const inspector = useRef<HTMLDivElement>(null);
  const list = useRef<HTMLDivElement>(null);
  const opener = useRef<HTMLButtonElement | null>(null);
  useEffect(() => {
    if (user) inspector.current?.focus();
  }, [user]);
  const queuePath = user && `${path}/queues/${segment(user)}`;
  const queueTarget = `${target} / ${user}`;
  const observationPath = queuePath && `${queuePath}/dispatch`;
  const dispatch = useObservation<Schema['QueueDispatch']>(observationPath, revision);
  const queue = dispatch.data?.queue;
  const head = queue?.head;
  const verify = readback(observationPath, queueState);

  function close() {
    setUser('');
    (opener.current?.isConnected ? opener.current : list.current)?.focus();
    opener.current = null;
  }

  return <div className={`queue-workspace ${user ? 'has-inspector' : ''}`}>
    <div className="queue-list" ref={list} tabIndex={-1}>
      <Panel title={t('Queue lookup')}>
        <Lookup label={t('Effective user')} value={user} select={setUser} />
      </Panel>
      <Panel title={t('Active queues')}>
        <Queues path={path} revision={revision} openQueue={(value, button) => {
          opener.current = button;
          setUser(value);
          if (value === user) inspector.current?.focus();
        }} selected={user} />
      </Panel>
    </div>
    {user && <div className="queue-inspector" ref={inspector} tabIndex={-1} role="region" aria-label={t('Queue investigation')}>
      <Panel title={t('Queue investigation')} action={<button onClick={close}>{t('Close inspector')}</button>}>
        <p className="target identifier">{displayTarget} / {identityLabel(user, queue?.display_alias)}</p>
        {dispatch.data && queue && <>
          <h3>{t('Observed dispatch blockers')}</h3>
          {dispatch.data.blockers.length
            ? <ul className="queue-blockers">{dispatch.data.blockers.map(blocker =>
                <li className="badge amber" key={blocker}>{words(blocker)}</li>)}</ul>
            : <p className="status">{t('No dispatch blockers observed.')}</p>}
          <Fields data={{
            hold: queue.held ? t('Held') : t('Not held'),
            pending: queue.pending_count, weight: queue.weight, deficit: queue.deficit,
            next_provider_slot: dispatch.data.provider_next_slot_at, next_user_slot: dispatch.data.user_next_allowed_at,
            observed_at: dispatch.data.observed_at,
          }} />
          <h3>{t('Head job')}</h3>
          {head ? <>
            <Fields data={{ job_id: head.id, state: head.state, ready_at: head.ready_at, business_deadline: head.expires_at }} />
            <button onClick={() => setJob(head.id)}>{t('Inspect head job')}</button>
          </> : <p className="status">{t('No head job observed.')}</p>}
          {control && <div className="actions">
            <Action control={control} title={queue.held ? 'Release queue' : 'Hold queue'} target={queueTarget}
              path={`${queuePath}/hold`} values={{ held: !queue.held }} unavailable={needsFresh(dispatch)} verify={verify}
              note={queue.held ? 'Releasing removes the manual hold. Other dispatch blockers can remain.'
                : 'A hold gates dispatch and preserves existing leases.'} />
            <Action control={control} title="Edit user alias" target={queueTarget}
              path={`${queuePath}/display-alias`} field={aliasField(queue.display_alias)}
              unavailable={needsFresh(dispatch)} verify={verify} note={aliasNote} />
            <Action control={control} title="Set queue weight" target={queueTarget}
              path={`${queuePath}/weight`} field={numeric('weight', 'Weight', queue.weight)}
              unavailable={needsFresh(dispatch)} verify={verify}
              note="Changes this queue’s share of dispatch credit." />
          </div>}
          <Details data={dispatch.data} />
        </>}
        <Status result={dispatch} />
      </Panel>
      <Panel title={t('Job lookup')}>
        <Lookup label={t('Job ID')} value={job} select={setJob} clear={() => setJob('')} />
      </Panel>
      {job && <Job key={`${queuePath}/${job}`} path={`${queuePath}/jobs/${segment(job)}`}
        target={`${queueTarget} / ${job}`} {...{ revision, control }} />}
    </div>}
  </div>;
}

function Job({ path, target, revision, control }: ScopedControls) {
  const { t } = useLocale();
  const result = useObservation<Schema['Job']>(path, revision);
  const job = result.data;
  const active = job && ['pending', 'leased', 'retry_wait'].includes(job.state);
  const action = (title: string, endpoint: string, reason: string | undefined, options: CommandOptions) =>
    <Action {...options} {...{ control, title, target }} method="POST" path={`${path}/${endpoint}`}
      unavailable={needsFresh(result) || reason} verify={readback(path, jobState)} />;
  return <>
    <Panel title={t('Job lifecycle')} wide>
      {job && <>
        <Fields data={{
          job_id: job.id, state: job.state, is_queue_head: job.is_queue_head,
          attempt_count: job.attempt_count, transition_version: job.transition_version,
          ready_at: job.ready_at, business_deadline: job.expires_at, cancellation_requested: job.cancellation_requested,
          lease: job.lease,
        }} />
        {control && <div className="actions">
          {action('Cancel job', 'cancel', !active ? 'The job is already terminal.'
            : job.cancellation_requested ? 'Cancellation has already been requested.' : undefined, {
            note: 'Cancels queued work or requests cancellation of a started job.',
          })}
          {action('Expire job', 'expire', !active ? 'The job is already terminal.'
            : job.lease ? 'A leased job cannot be expired by this command.' : undefined, {
            note: 'The scheduler checks that the job is overdue and unleased.',
          })}
          {action('Wake retry', 'retry-wake', job.state === 'retry_wait' && job.is_queue_head
            ? undefined : 'Only a retrying queue head can be woken.', {
            values: { expected_transition_version: job.transition_version },
            note: 'Makes this retry eligible by time, subject to the other dispatch gates.',
          })}
        </div>}
        <Details data={job} />
      </>}
      <Status result={result} />
    </Panel>
    <Panel title={t('Job deliveries')} wide>
      <Paged<Schema['JobDeliveries']> path={`${path}/deliveries`} revision={revision} nextCursor={data =>
        data.next_after_transition_version ? { after_transition_version: data.next_after_transition_version } : null
      }>{data => <Deliveries deliveries={data.deliveries} />}</Paged>
    </Panel>
  </>;
}

function Deliveries({ deliveries }: { deliveries: Schema['Delivery'][] }) {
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

export function Outbox({ revision }: { revision: number }) {
  const { t } = useLocale();
  const health = useObservation<Schema['OutboxHealth']>(query('/api/v1/outbox/health', { limit: 100 }), revision);
  const data = health.data;
  return <div className="grid">
    <Panel title={t('Outbox health')} wide>
      {data && <Fields data={{
        sample: `${data.sampled_count} / ${data.sample_limit} · ${data.complete ? t('Complete') : t('Partial')}`,
        ready_to_claim: data.ready_to_claim, claimed: data.claimed, generation_exhausted: data.generation_exhausted,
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

function Reconcile({ title, repairTitle, base, repair, target, revision, control }: Controls & {
  title: string; repairTitle: string; base: string; repair: string; target: string;
}) {
  const { t } = useLocale();
  const [limit, setLimit] = useState(100);
  const observationPath = query(`${base}/reconciliation`, { limit });
  const result = useObservation<Schema[
    'GlobalCapacityReconciliation' | 'PartitionReconciliation' | 'QueueReconciliation'
  ]>(observationPath, revision);
  const data = result.data;
  return <Panel title={t(title)}>
    <form className="lookup" onSubmit={event => {
      event.preventDefault();
      setLimit(Number(new FormData(event.currentTarget).get('limit')));
    }}>
      <label>{t('Scan budget')}<input type="number" name="limit" min="1" max="1000" defaultValue={limit} required /></label>
      <button>{t('Set budget')}</button>
    </form>
    {data && <>
      <p className={data.complete && data.is_consistent ? 'success' : 'warning'}>
        {data.complete ? (data.is_consistent ? t('Consistent') : t('Drift detected')) : t('Incomplete scan')}
      </p>
      <Fields data={data} />
      <Action control={control} title={repairTitle} target={target} method="POST"
        path={`${base}/${repair}`} values={{ limit }}
        unavailable={needsFresh(result) || (!data.complete ? 'The scan must complete before repair.'
          : data.is_consistent ? 'The scan found no drift to repair.' : undefined)}
        verify={readback(observationPath)}
        note="The scheduler recounts under writer locks using this scan budget." />
    </>}
    <Status result={result} />
  </Panel>;
}

export function Reconciliation({ path, target, user, setUser, revision, control }: Controls & SelectUser & { path: string | null; target: string }) {
  const { t } = useLocale();
  return <div className="grid">
    <Reconcile title="Global capacity" repairTitle="Repair global capacity" base="/api/v1/capacity" repair="repair" target="Global capacity" {...{ revision, control }} />
    {path && <Reconcile key={path} title="Partition counters" repairTitle="Repair partition counters" base={path} repair="repair-counters" {...{ target, revision, control }} />}
    {path && <Panel title={t('Queue target')} wide><Lookup label={t('Effective user')} value={user} select={setUser} /></Panel>}
    {path && user && <Reconcile key={`${path}/${user}`} title="Queue head and count" repairTitle="Repair queue head and count"
      base={`${path}/queues/${segment(user)}`} repair="repair" target={`${target} / ${user}`} {...{ revision, control }} />}
  </div>;
}

export function UserRates({ scope, user, setUser, revision, control }: Controls & SelectUser & { scope: Scope }) {
  const { t } = useLocale();
  const [level, setLevel] = useState<'provider' | 'tenant' | 'namespace'>('provider');
  const [namespace, tenant, provider] = scope;
  const keys = {
    namespace: `/namespaces/${segment(namespace)}`,
    tenant: `/namespaces/${segment(namespace)}/tenants/${segment(tenant)}`,
    provider: `/namespaces/${segment(namespace)}/tenants/${segment(tenant)}/providers/${segment(provider)}`,
  };
  const path = user && `/api/v1/user-rates${keys[level]}/users/${segment(user)}`;
  const result = useObservation<Schema['RatePolicy']>(path, revision);
  const data = result.data;
  const target = `${scope.slice(0, { namespace: 1, tenant: 2, provider: 3 }[level]).join(' / ')} / ${user}`;
  return <div className="grid">
    <Panel title={t('Rate lookup')}>
      <label>{t('Rate scope')}<select value={level} onChange={event => {
        const level = event.currentTarget.value;
        if (level === 'provider' || level === 'tenant' || level === 'namespace') setLevel(level);
      }}>
        <option value="provider">{t('Provider')}</option><option value="tenant">{t('Tenant')}</option><option value="namespace">{t('Namespace')}</option>
      </select></label>
      <Lookup label={t('Effective user')} value={user} select={setUser} />
    </Panel>
    <Panel title={t('User start rate')}>
      {user ? <p className="target">{target}</p> : <p className="empty">{t('Enter a user to inspect the selected rate key.')}</p>}
      {data && <>
        <Fields data={data} />
        <Action control={control} title="Set user rate" {...{ path, target }}
          field={decimal(data.start_interval_us)} unavailable={needsFresh(result)}
          verify={readback<Schema['RatePolicy']>(path)} note="Changes the minimum start spacing for this exact user rate scope." />
      </>}
      <Status result={result} />
    </Panel>
  </div>;
}

export function Metrics({ revision }: { revision: number }) {
  const { t } = useLocale();
  const result = useRequest('/api/metrics', revision, readMetrics);
  const [filter, setFilter] = useState('');
  const lines = result.data?.split('\n').filter(line => line.toLowerCase().includes(filter.toLowerCase()));
  return <Panel title={t('Prometheus metrics')}>
    <label>{t('Filter metric lines')}<input value={filter} onChange={event => setFilter(event.target.value)} /></label>
    {lines && <pre className="metrics">{lines.some(Boolean) ? lines.join('\n') : t('No matching lines.')}</pre>}
    <Status result={result} />
  </Panel>;
}
