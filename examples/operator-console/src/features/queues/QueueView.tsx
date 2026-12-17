import { useEffect, useRef } from 'react';
import { segment, validIdentifier } from '../../api';
import type { Schema } from '../../api';
import { IdentifierLookup } from '../../components/IdentifierLookup';
import { Details, Fields, Panel, Status } from '../../components/Observations';
import { useObservation } from '../../hooks/useObservation';
import { useLocale } from '../../i18n';
import { Action, aliasField, aliasNote, needsFresh, numeric } from '../commands/CommandAction';
import { readback } from '../commands/commands';
import type { ScopedControls } from '../commands/commands';
import { StartRateEstimate } from '../rates/StartRateEstimate';
import type { SelectUser } from '../../scope';
import { ActiveQueues } from './ActiveQueues';
import { JobInspector } from './JobInspector';
import { identityLabel } from './aliases';

function queueState(data: Schema['QueueDispatch']) {
  return { display_alias: data.queue.display_alias, held: data.queue.held, weight: data.queue.weight, head_job: data.queue.head?.id };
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
  const userInterval = dispatch.data && !dispatch.data.blockers.includes('user_rate_policy_mismatch')
    ? dispatch.data.stored_user_start_interval_us ?? dispatch.data.user_start_interval_us
    : undefined;
  const verify = readback(observationPath, queueState);

  function close() {
    setUser('');
    (opener.current?.isConnected ? opener.current : list.current)?.focus();
    opener.current = null;
  }

  return <div className={`queue-workspace ${user ? 'has-inspector' : ''}`}>
    <div className="queue-list" ref={list} tabIndex={-1}>
      <Panel title={t('Queue lookup')}>
        <IdentifierLookup label={t('Effective user')} value={user} select={setUser} />
      </Panel>
      <Panel title={t('Active queues')}>
        <ActiveQueues path={path} revision={revision} openQueue={(value, button) => {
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
          {userInterval !== undefined && <StartRateEstimate title="Estimated queue start-rate ceiling" interval={userInterval}
            providerInterval={dispatch.data.provider_start_interval_us}
            note="The lower of the provider and user ceilings. Actual starts depend on other queues, job readiness, and how long jobs occupy a slot." />}
          <h3>{t('Head job')}</h3>
          {head ? <>
            <Fields data={{ job_id: head.id, state: head.state, ready_at: head.ready_at, business_deadline: head.expires_at }} />
            <button disabled={!validIdentifier(head.id)} onClick={() => setJob(head.id)}>{t('Inspect head job')}</button>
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
        <IdentifierLookup label={t('Job ID')} value={job} select={setJob} clear={() => setJob('')} />
      </Panel>
      {job && <JobInspector key={`${queuePath}/${job}`} path={`${queuePath}/jobs/${segment(job)}`}
        target={`${queueTarget} / ${job}`} {...{ revision, control }} />}
    </div>}
  </div>;
}
