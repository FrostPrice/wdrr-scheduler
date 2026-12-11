import { useRef, useState } from 'react';
import { sendCommand, toRequestError } from '../../api';
import type { CommandBody, Connection } from '../../api';
import type { Command, Receipt } from './commands';

const activityLimit = 100;

export function useCommands(connection: Connection | undefined, refresh: () => void) {
  const [command, setCommand] = useState<Command | null>(null);
  const [phase, setPhase] = useState<'send' | 'observe' | null>(null);
  const [entries, setEntries] = useState<Receipt[]>([]);
  const [notice, setNotice] = useState<Receipt | null>(null);
  const busy = useRef(false);
  const sequence = useRef(0);
  const control = connection && !connection.read_only && phase === null ? setCommand : null;

  async function observeTarget(entry: Receipt): Promise<Receipt> {
    setPhase('observe');
    try {
      const data = await entry.verify();
      return { ...entry, observation: { data, fetched: Date.now() } };
    } catch (error) {
      return { ...entry, observation: { error: toRequestError(error) } };
    }
  }

  async function send(active: Command, body: CommandBody) {
    if (busy.current || !connection || connection.read_only) return;
    busy.current = true;
    setCommand(null);
    setPhase('send');
    setNotice(null);
    const entry: Receipt = {
      id: ++sequence.current,
      sentAt: Date.now(),
      title: active.title,
      target: active.target,
      server: connection.url,
      reason: body.reason,
      verify: active.verify,
    };
    try {
      try {
        entry.data = await sendCommand(active.path, active.method, body);
      } catch (error) {
        entry.error = toRequestError(error);
      }
      const receipt = await observeTarget(entry);
      setEntries(previous => [receipt, ...previous].slice(0, activityLimit));
      setNotice(receipt);
      refresh();
    } finally {
      busy.current = false;
      setPhase(null);
    }
  }

  async function recheck(entry: Receipt) {
    if (busy.current) return;
    busy.current = true;
    try {
      const receipt = await observeTarget(entry);
      setEntries(previous => previous.map(item => item.id === entry.id ? receipt : item));
      setNotice(receipt);
      refresh();
    } finally {
      busy.current = false;
      setPhase(null);
    }
  }

  return {
    command, control, phase, entries, notice, send, recheck,
    closeCommand: () => setCommand(null),
    dismissNotice: () => setNotice(null),
  };
}
