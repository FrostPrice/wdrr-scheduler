import { useEffect } from 'react';

const refreshIntervalMs = 15_000;

export function useAutoRefresh(view: string | null, refresh: () => void) {
  useEffect(() => {
    if (!view) return;
    const timer = window.setInterval(() => {
      if (!document.hidden) refresh();
    }, refreshIntervalMs);
    return () => window.clearInterval(timer);
  }, [view, refresh]);
}
