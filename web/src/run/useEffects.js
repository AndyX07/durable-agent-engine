import { useEffect, useState } from 'react';
import { getEffects } from '../api.js';

const POLL_MS = 3000;
const SETTLE_MS = 250;

// useEffects reads the run's ledger again whenever the run's event log moves,
// a moment after a burst settles. A claim is not an event, though: a call in
// progress, or one whose worker died partway, shows up only in the table. So
// while the run is active the ledger is also read every few seconds.
export function useEffects(runId, lastSeq, active) {
  const [effects, setEffects] = useState(null); // null until the first read
  const [error, setError] = useState('');
  const [tick, setTick] = useState(0);

  useEffect(() => {
    if (!active) return undefined;
    const timer = setInterval(() => setTick((n) => n + 1), POLL_MS);
    return () => clearInterval(timer);
  }, [active]);

  useEffect(() => {
    const controller = new AbortController();
    const timer = setTimeout(() => {
      getEffects(runId, controller.signal)
        .then((list) => {
          setEffects(list);
          setError('');
        })
        .catch((err) => {
          if (err.name !== 'AbortError') setError(err.message);
        });
    }, SETTLE_MS);
    return () => {
      clearTimeout(timer);
      controller.abort();
    };
  }, [runId, lastSeq, tick]);

  return { effects, error };
}
