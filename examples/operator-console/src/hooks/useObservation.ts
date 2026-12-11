import { useEffect, useState } from 'react';
import { readJson, toRequestError } from '../api';
import type { RequestError } from '../api';

export type Observation<T = unknown> = {
  loading: boolean;
  data?: T;
  error?: RequestError;
  fetched?: number;
};

export function useObservation<T extends object>(path: string | null, revision: number): Observation<T> {
  return useRequest(path, revision, readJson<T>);
}

export function useRequest<T>(
  path: string | null, revision: number, read: (path: string, signal: AbortSignal) => Promise<T>,
): Observation<T> {
  const [result, setResult] = useState<(Observation<T> & { path: string; revision: number }) | null>(null);
  useEffect(() => {
    if (!path) return;
    const controller = new AbortController();
    setResult(previous => ({
      ...(previous?.path === path ? previous : { path }), revision, loading: true,
    }));
    read(path, controller.signal).then(
      data => {
        if (!controller.signal.aborted) setResult({ path, revision, data, loading: false, fetched: Date.now() });
      },
      (error: unknown) => {
        if (!controller.signal.aborted) {
          setResult(previous => ({ ...previous, path, revision, loading: false, error: toRequestError(error) }));
        }
      },
    );
    return () => controller.abort();
  }, [path, revision, read]);
  if (!path || result?.path !== path) return { loading: Boolean(path) };
  return result.revision !== revision ? { ...result, loading: true } : result;
}
