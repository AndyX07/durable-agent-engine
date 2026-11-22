import { useEffect, useState } from 'react';
import { listRuns } from '../api.js';
import { taskLabel } from '../run/labels.js';
import { ago, statusText } from '../format.js';

const REFRESH_MS = 4000;

export default function RunList({ selectedId, onSelect, refreshKey }) {
  const [runs, setRuns] = useState(null);
  const [error, setError] = useState('');

  useEffect(() => {
    let controller = new AbortController();
    const load = () => {
      controller.abort();
      controller = new AbortController();
      listRuns(controller.signal)
        .then((list) => {
          setRuns(list);
          setError('');
        })
        .catch((err) => {
          if (err.name !== 'AbortError') setError('Coordinator unreachable');
        });
    };
    load();
    const timer = setInterval(load, REFRESH_MS);
    return () => {
      clearInterval(timer);
      controller.abort();
    };
  }, [refreshKey]);

  return (
    <nav className="runs" aria-label="Runs">
      <h2>Runs</h2>
      {error && <p className="runs-error">{error}</p>}
      {runs === null && !error && <p className="muted">Loading…</p>}
      {runs?.length === 0 && <p className="muted">No runs yet. Start one above.</p>}
      <ul>
        {runs?.map((run) => (
          <li key={run.id}>
            <button
              type="button"
              className={`run-item${run.id === selectedId ? ' run-item-selected' : ''}`}
              onClick={() => onSelect(run.id)}
              aria-current={run.id === selectedId ? 'page' : undefined}
            >
              <span className="run-item-goal">{taskLabel(run.goal)}</span>
              <span className="run-item-meta">
                <span className={`pill pill-${run.status}`}>{statusText[run.status]}</span>
                <span>{ago(run.submitted_at)}</span>
              </span>
            </button>
          </li>
        ))}
      </ul>
    </nav>
  );
}
