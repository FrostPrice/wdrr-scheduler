import type { MutationMethod } from '../../api';
import type { Observation } from '../../hooks/useObservation';
import { useLocale } from '../../i18n';
import type { Command, CommandControl, CommandField } from './commands';

export const decimal = (value: string): CommandField => ({ key: 'start_interval_us', label: 'Start interval (µs)', value });
export const aliasField = (value?: string | null): CommandField => ({ key: 'display_alias', label: 'Display alias', value: value ?? '' });
export const aliasNote = 'Leave the display alias empty to clear it.';
export const numeric = (key: 'weight' | 'max_in_flight' | 'max_unstarted', label: string, value: number): CommandField => ({ key, label, value });
const fresh = (observation: Observation) => observation.data !== undefined && !observation.error && !observation.loading;
export const needsFresh = (observation: Observation) => fresh(observation) ? undefined : 'Wait for a fresh observation.';

export function Action({ control, title, path, target, method = 'PUT', values, field, note, unavailable, verify }: Omit<Command, 'method'> & {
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
