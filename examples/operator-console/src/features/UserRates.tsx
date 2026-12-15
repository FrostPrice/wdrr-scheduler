import { useState } from 'react';
import { segment } from '../api';
import type { Schema } from '../api';
import { IdentifierLookup } from '../components/IdentifierLookup';
import { Fields, Panel, Status } from '../components/Observations';
import { useObservation } from '../hooks/useObservation';
import { useLocale } from '../i18n';
import type { Scope, SelectUser } from '../scope';
import { Action, decimal, needsFresh } from './commands/CommandAction';
import { readback } from './commands/commands';
import type { Controls } from './commands/commands';
import { StartRateEstimate } from './rates/StartRateEstimate';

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
      <IdentifierLookup label={t('Effective user')} value={user} select={setUser} />
    </Panel>
    <Panel title={t('User start rate')}>
      {user ? <p className="target">{target}</p> : <p className="empty">{t('Enter a user to inspect the selected rate key.')}</p>}
      {data && <>
        <Fields data={data} />
        <StartRateEstimate interval={data.start_interval_us}
          note={level === 'provider' ? 'This ceiling applies to this user within the selected provider partition.'
            : 'This ceiling is shared by this user across providers in the selected scope.'} />
        <Action control={control} title="Set user rate" {...{ path, target }}
          field={decimal(data.start_interval_us)} unavailable={needsFresh(result)}
          verify={readback<Schema['RatePolicy']>(path)} note="Changes the minimum start spacing for this exact user rate scope." />
      </>}
      <Status result={result} />
    </Panel>
  </div>;
}
