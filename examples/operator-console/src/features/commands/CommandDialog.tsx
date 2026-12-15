import { useEffect, useRef, useState } from 'react';
import type { FormEvent } from 'react';
import type { CommandBody } from '../../api';
import { Fields } from '../../components/Observations';
import { useLocale } from '../../i18n';
import { parseStartInterval } from '../rates/rates';
import { StartRateEstimate } from '../rates/StartRateEstimate';
import type { Command } from './commands';

export function CommandDialog({ command, server, calculatedInterval, close, send }: {
  command: Command;
  server: string;
  calculatedInterval?: string;
  close: () => void;
  send: (command: Command, body: CommandBody) => Promise<void>;
}) {
  const { t } = useLocale();
  const ref = useRef<HTMLDialogElement>(null);
  const [error, setError] = useState('');
  const [interval, setInterval] = useState(command.field?.key === 'start_interval_us' ? command.field.value : '');
  useEffect(() => { ref.current?.showModal(); }, []);
  const { title, target, note, field, values } = command;
  const route = command.path.slice(4);
  const isAlias = field?.key === 'display_alias';
  const isDecimal = field?.key === 'start_interval_us';
  function updateInterval(value: string) {
    setInterval(value);
    setError('');
  }

  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    const reason = data.get('reason');
    if (typeof reason !== 'string' || !reason.trim() || reason.includes('\0') || new TextEncoder().encode(reason).length > 255) {
      setError('Enter an audit reason of at most 255 UTF-8 bytes.');
      return;
    }
    let body: CommandBody = { ...values, reason };
    if (field) {
      const value = String(data.get('value') ?? '');
      if (isAlias && (value.includes('\0') || new TextEncoder().encode(value).length > 255)) {
        setError('Enter a display alias of at most 255 UTF-8 bytes.');
        return;
      }
      if (isDecimal && parseStartInterval(value) === null) {
        setError('Enter an interval at most 9223372036854775807.');
        return;
      }
      switch (field.key) {
        case 'display_alias': body = { reason, display_alias: value || null }; break;
        case 'start_interval_us': body = { reason, start_interval_us: value }; break;
        case 'weight': body = { reason, weight: Number(value) }; break;
        case 'max_in_flight': body = { reason, max_in_flight: Number(value) }; break;
        case 'max_unstarted': body = { reason, max_unstarted: Number(value) }; break;
      }
    }
    void send(command, body);
  }
  return <dialog ref={ref} onCancel={close} aria-labelledby="command-title">
    <form onSubmit={submit}>
      <h2 id="command-title">{t(title)}</h2>
      <p className="command-target">{server} · {target === 'Global capacity' ? t('Global capacity') : target}</p>
      <p className="route">{command.method} {route}</p>
      {note && <p>{t(note)}</p>}
      {values && <Fields data={values} />}
      {field?.key === 'start_interval_us'
        ? <>
          <label>{t(field.label)}
            <input name="value" required value={interval} onChange={event => updateInterval(event.currentTarget.value)}
              autoFocus pattern="[1-9][0-9]{0,18}" inputMode="numeric" />
          </label>
          {calculatedInterval && <div className="actions">
            <button type="button" onClick={() => updateInterval(calculatedInterval)}>{t('Use calculated interval')}</button>
          </div>}
          <StartRateEstimate interval={interval} title="Start-rate preview" />
        </>
        : field && <label>{t(field.label)}
          <input name="value" required={!isAlias} defaultValue={field.value} autoFocus
            maxLength={isAlias ? 255 : undefined}
            type={isAlias ? 'text' : 'number'} min={1} max={2147483647} step={1} inputMode={isAlias ? undefined : 'numeric'} />
        </label>}
      <label>{t('Audit reason')}<input name="reason" required maxLength={255} placeholder="maintenance" autoFocus={!field} /></label>
      {error && <p className="warning" role="alert">{t(error)}</p>}
      <div className="actions"><button type="button" onClick={close}>{t('Back')}</button><button className="primary">{t('Confirm')}</button></div>
    </form>
  </dialog>;
}
