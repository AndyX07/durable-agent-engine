import { useEffect, useState } from 'react';
import { listFiles } from '../api.js';

const SETTLE_MS = 250;

// useFiles reads the run's files again whenever its event log moves. A file
// is only ever written by a tool call, and every tool call ends with a
// tool_called event, so no separate polling is needed.
export function useFiles(runId, lastSeq) {
  const [files, setFiles] = useState(null); // null until the first read
  const [error, setError] = useState('');

  useEffect(() => {
    const controller = new AbortController();
    const timer = setTimeout(() => {
      listFiles(runId, controller.signal)
        .then((list) => {
          setFiles(list);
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
  }, [runId, lastSeq]);

  return { files, error };
}
