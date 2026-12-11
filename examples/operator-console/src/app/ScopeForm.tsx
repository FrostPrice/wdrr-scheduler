import { useState } from 'react';
import { validIdentifier } from '../api';
import { useLocale } from '../i18n';
import type { Scope } from '../scope';

export function ScopeForm({ apply, disabled }: { apply: (scope: Scope) => void; disabled: boolean }) {
  const { t } = useLocale();
  const [error, setError] = useState('');
  return <form className="scope-form" onSubmit={event => {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    const [namespace, tenant, provider] = ['namespace', 'tenant', 'provider'].map(name => data.get(name));
    if (!validIdentifier(namespace) || !validIdentifier(tenant) || !validIdentifier(provider)) {
      setError('Use identifiers of at most 255 UTF-8 bytes.');
      return;
    }
    setError('');
    apply([namespace, tenant, provider]);
  }}>
    <label>{t('Namespace')}<input name="namespace" placeholder="sample" required maxLength={255} /></label>
    <label>{t('Tenant')}<input name="tenant" placeholder="tenant" required maxLength={255} /></label>
    <label>{t('Provider')}<input name="provider" placeholder="provider" required maxLength={255} /></label>
    <button className="primary" disabled={disabled}>{t('Watch partition')}</button>
    {error && <p className="warning" role="alert">{t(error)}</p>}
  </form>;
}
