import type { Schema } from '../../api';
import { Details, Fields, Panel, Status } from '../../components/Observations';
import { Paged } from '../../components/Paged';
import { useObservation } from '../../hooks/useObservation';
import { useLocale } from '../../i18n';
import { Deliveries } from '../Deliveries';
import { Action, needsFresh } from '../commands/CommandAction';
import { readback } from '../commands/commands';
import type { CommandOptions, ScopedControls } from '../commands/commands';

function jobState(data: Schema['Job']) {
  return { state: data.state, cancellation_requested: data.cancellation_requested,
    ready_at: data.ready_at, is_queue_head: data.is_queue_head, transition_version: data.transition_version };
}

export function JobInspector({ path, target, revision, control }: ScopedControls) {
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
