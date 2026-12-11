import { readJson } from '../../api';
import type { MutationMethod, RequestError, Schema } from '../../api';

type NumericKey = 'max_in_flight' | 'max_unstarted' | 'weight';
type EditableRequests = Schema['ProviderConcurrencyRequest'] & Schema['UnstartedCapacityRequest']
  & Schema['WeightRequest'] & Schema['DisplayAliasRequest'] & Schema['ProviderRateRequest'];

export type CommandField = {
  [Key in NumericKey]: { key: Key; label: string; value: EditableRequests[Key] };
}[NumericKey] | {
  key: 'display_alias'; label: string; value: NonNullable<EditableRequests['display_alias']>;
} | {
  key: 'start_interval_us'; label: string; value: EditableRequests['start_interval_us'];
};

type ValuesOnly<T> = T extends { reason: string } ? Omit<T, 'reason'> : never;
export type CommandValues = ValuesOnly<Schema[
  'PauseRequest' | 'DrainRequest' | 'HoldRequest' | 'RetryWakeRequest' | 'RepairRequest'
]>;

export type CommandOptions = {
  note?: string;
  field?: CommandField;
  values?: CommandValues;
  unavailable?: string;
};

type Readback = () => Promise<object>;
export type Command = CommandOptions & {
  title: string;
  target: string;
  path: string;
  method: MutationMethod;
  verify: Readback;
};

export type CommandControl = ((command: Command) => void) | null;

type CommandObservation = { data: object; fetched: number; error?: never }
  | { error: RequestError; data?: never; fetched?: never };

export type Receipt = Pick<Command, 'title' | 'target' | 'verify'> & {
  id: number;
  sentAt: number;
  server: string;
  reason: string;
  data?: Record<string, unknown>;
  error?: RequestError;
  observation?: CommandObservation;
};

export function readback<T extends object>(path: string, project?: (data: T) => object): Readback {
  return async () => {
    const data = await readJson<T>(path);
    return project ? project(data) : data;
  };
}

export type Controls = { revision: number; control: CommandControl };
export type ScopedControls = Controls & { path: string; target: string };
