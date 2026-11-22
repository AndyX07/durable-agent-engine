import { useEffect, useReducer, useState } from 'react';
import { getRun } from '../api.js';
import { initialRun, runReducer } from '../run/runModel.js';
import { useRunEvents } from '../run/useRunEvents.js';
import { taskLabel } from '../run/labels.js';
import { workerColor } from '../run/workers.js';
import { count, statusText } from '../format.js';
import TaskTree from './TaskTree.jsx';
import TaskDetail from './TaskDetail.jsx';
import ClusterPanel from '../cluster/ClusterPanel.jsx';

const connectionText = {
  connecting: 'Connecting',
  live: 'Live',
  polling: 'Live (polling)',
  reconnecting: 'Reconnecting',
};

const connectionHint = {
  live: 'Events arrive as they commit.',
  polling: "The coordinator lost its Postgres listener, so it re-reads this run's events every second until it is back.",
  reconnecting: 'The stream dropped. Reopening from the last event applied, so nothing is missed or repeated.',
  connecting: 'Reading the run’s history.',
};

// RunView is mounted once per run (keyed by its ID), so its state starts empty
// for each run and is rebuilt entirely from that run's events.
export default function RunView({ runId, cluster }) {
  const [run, dispatch] = useReducer(runReducer, runId, initialRun);
  const connection = useRunEvents(runId, dispatch);
  const [selected, setSelected] = useState(null);
  const [answer, setAnswer] = useState('');

  // The final answer is not in the event log; read it once the run is over.
  useEffect(() => {
    if (run.status === 'active') return undefined;
    const controller = new AbortController();
    getRun(runId, controller.signal)
      .then((view) => setAnswer(view.result ?? ''))
      .catch(() => {});
    return () => controller.abort();
  }, [runId, run.status]);

  const selectedId = selected && run.tasks[selected] ? selected : run.rootId;
  const tasks = Object.values(run.tasks);
  const finished = tasks.filter((task) => task.status === 'completed' || task.status === 'dead').length;

  return (
    <section className="run">
      <ClusterPanel {...cluster} runId={runId} tasks={run.tasks} onSelectTask={setSelected} />
      <header className="run-head">
        <div className="run-title">
          <h1>{run.goal ? taskLabel(run.goal) : 'Loading run…'}</h1>
          <p className="run-sub">
            <span className={`pill pill-${run.status}`}>{statusText[run.status]}</span>
            <span>
              {finished}/{count(tasks.length, 'task')} finished
            </span>
            <span>{count(run.tokens, 'token')}</span>
            <span className="mono" title="Events applied: the cursor a reconnect resumes from">
              event {run.lastSeq}
            </span>
          </p>
        </div>
        <span className={`connection connection-${connection}`} title={connectionHint[connection]}>
          <span className="dot" /> {connectionText[connection]}
        </span>
      </header>

      {run.workers.length > 0 && (
        <ul className="legend" aria-label="Workers in this run">
          {run.workers.map((worker) => (
            <li key={worker}>
              <span className="swatch" style={{ background: workerColor(worker) }} /> {worker}
            </li>
          ))}
          <li>
            <span className="swatch swatch-unassigned" /> unassigned
          </li>
        </ul>
      )}

      <div className="run-body">
        <TaskTree run={run} selectedId={selectedId} onSelect={setSelected} />
        <TaskDetail task={run.tasks[selectedId]} isRoot={selectedId === run.rootId} answer={answer} />
      </div>
    </section>
  );
}
