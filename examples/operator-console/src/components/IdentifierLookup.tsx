import { useState } from 'react';
import { validIdentifier } from '../api';
import { useLocale } from '../i18n';

export function IdentifierLookup({ label, value, select, clear }: { label: string; value: string; select: (value: string) => void; clear?: () => void }) {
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
