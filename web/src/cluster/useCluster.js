import { useCallback, useEffect, useRef, useState } from 'react';
import { getCluster } from '../api.js';

const REFRESH_MS = 2000;

// useCluster polls GET /cluster. It keeps the last good answer while the
// coordinator is unreachable, so the panel shows stale data marked as such
// rather than going blank.
export function useCluster() {
  const [cluster, setCluster] = useState(null);
  const [error, setError] = useState('');
  const load = useRef(() => {});

  useEffect(() => {
    let controller = new AbortController();
    load.current = () => {
      controller.abort();
      controller = new AbortController();
      getCluster(controller.signal)
        .then((next) => {
          setCluster(next);
          setError('');
        })
        .catch((err) => {
          if (err.name !== 'AbortError') setError('Coordinator unreachable');
        });
    };
    load.current();
    const timer = setInterval(() => load.current(), REFRESH_MS);
    return () => {
      clearInterval(timer);
      controller.abort();
    };
  }, []);

  const refresh = useCallback(() => load.current(), []);
  return { cluster, error, refresh };
}
