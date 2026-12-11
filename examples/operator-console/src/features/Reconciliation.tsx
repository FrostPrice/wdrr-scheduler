import { useState } from 'react';
import { query, segment } from '../api';
import type { Schema } from '../api';
import { IdentifierLookup } from '../components/IdentifierLookup';
import { Fields, Panel, Status } from '../components/Observations';
import { useObservation } from '../hooks/useObservation';
import { useLocale } from '../i18n';
import type { SelectUser } from '../scope';
import { Action, needsFresh } from './commands/CommandAction';
import { readback } from './commands/commands';
import type { Controls } from './commands/commands';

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
    {path && <Panel title={t('Queue target')} wide><IdentifierLookup label={t('Effective user')} value={user} select={setUser} /></Panel>}
    {path && user && <Reconcile key={`${path}/${user}`} title="Queue head and count" repairTitle="Repair queue head and count"
      base={`${path}/queues/${segment(user)}`} repair="repair" target={`${target} / ${user}`} {...{ revision, control }} />}
  </div>;
}
