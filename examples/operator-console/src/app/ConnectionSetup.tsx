import { useRef, useState } from 'react';
import type { FormEvent } from 'react';
import { configureConnection, toRequestError } from '../api';
import type { Connection } from '../api';
import { useLocale } from '../i18n';

const validationMessages: Record<string, string> = {
  invalid_management_url: 'Enter an HTTPS management URL or an explicit loopback HTTP URL.',
  invalid_management_token: 'Enter a valid bearer token.',
  invalid_console_setup: 'Check the connection details and try again.',
};

export function ConnectionSetup({ readOnly, connected, onConflict }: {
  readOnly: boolean;
  connected: (connection: Connection) => void;
  onConflict: () => void;
}) {
  const { t } = useLocale();
  const tokenInput = useRef<HTMLInputElement>(null);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState('');

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const field = tokenInput.current;
    if (pending || !field) return;

    const form = new FormData(event.currentTarget);
    setPending(true);
    setError('');
    try {
      const result = await configureConnection({
        url: String(form.get('url') ?? '').trim(),
        token: field.value,
        read_only: readOnly || form.has('read_only'),
      });
      field.value = '';
      connected(result);
    } catch (cause) {
      const { code } = toRequestError(cause);
      if (code === 'console_already_configured') {
        field.value = '';
        onConflict();
        return;
      }
      setError(validationMessages[code] ?? 'The launcher could not save the connection. Try again.');
    } finally {
      setPending(false);
    }
  }

  return <section className="panel setup-panel" aria-labelledby="setup-title">
    <h1 id="setup-title">{t('Connect to a scheduler')}</h1>
    <form className="setup-form" method="post" autoComplete="off" onSubmit={event => { void submit(event); }}>
      <label>{t('Management API URL')}
        <input name="url" type="url" placeholder="https://scheduler.example.com/management" required disabled={pending} />
      </label>
      <label>{t('Bearer token')}
        <input ref={tokenInput} type="password" autoComplete="off" spellCheck={false} required disabled={pending} />
      </label>
      <label className="toggle">
        <input name="read_only" type="checkbox" defaultChecked={readOnly} disabled={pending || readOnly} />
        {t('Read-only session')}
      </label>
      {error && <p className="warning" role="alert">{t(error)}</p>}
      <button className="primary" type="submit" disabled={pending}>{t(pending ? 'Saving connection…' : 'Connect')}</button>
    </form>
  </section>;
}
