import { useEffect, useReducer, useState } from 'react';
import { cancelRun, getRun } from '../api.js';
import { initialRun, isFinished, runReducer } from '../run/runModel.js';
import { useRunEvents } from '../run/useRunEvents.js';
import { useEffects } from '../run/useEffects.js';
import { useFiles } from '../run/useFiles.js';
import { fileOf } from '../run/files.js';
import { taskLabel } from '../run/labels.js';
import { count, statusText } from '../format.js';
import TaskTree from './TaskTree.jsx';
import TaskDetail from './TaskDetail.jsx';
import ClusterPanel from '../cluster/ClusterPanel.jsx';
import RunDrawer from './RunDrawer.jsx';
import FileView from './FileView.jsx';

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
  const [openPath, setOpenPath] = useState(null); // a file shown in place of the task details
  const [answer, setAnswer] = useState('');
  const ledger = useEffects(runId, run.lastSeq, run.status === 'active');
  const files = useFiles(runId, run.lastSeq);

  // Picking a task, anywhere on the page, brings its details back.
  const selectTask = (id) => {
    setSelected(id);
    setOpenPath(null);
  };

  // Every answer comes with its task_completed event. Runs finished before
  // events carried answers have none in their log, so for those the root's
  // answer is read once the run is over.
  const rootHasAnswer = Boolean(run.tasks[run.rootId]?.result);
  useEffect(() => {
    if (run.status === 'active' || rootHasAnswer) return undefined;
    const controller = new AbortController();
    getRun(runId, controller.signal)
      .then((view) => setAnswer(view.result ?? ''))
      .catch(() => {});
    return () => controller.abort();
  }, [runId, run.status, rootHasAnswer]);

  const selectedId = selected && run.tasks[selected] ? selected : run.rootId;
  const tasks = Object.values(run.tasks);
  const finished = tasks.filter(isFinished).length;

  return (
    <section className="run">
      <ClusterPanel {...cluster} runId={runId} tasks={run.tasks} onSelectTask={selectTask} />
      <header className="run-head">
        <div className="run-title">
          <h1>{run.goal ? taskLabel(run.goal) : 'Loading run…'}</h1>
          <p className="run-sub">
            <span className={`pill pill-${run.status}`}>{statusText[run.status]}</span>
            <span>
              {finished}/{count(tasks.length, 'task')} finished
            </span>
            <span>{count(run.tokens, 'token')}</span>
          </p>
        </div>
        <div className="run-actions">
          <span
            className={`connection connection-${connection}`}
            title={`${connectionHint[connection]} ${run.lastSeq} events applied; a reconnect resumes after the last one.`}
          >
            <span className="dot" /> {connectionText[connection]}
          </span>
          {/* Until the history has been read, "active" may only mean "not read yet". */}
          {run.caughtUp && run.status === 'active' && <CancelButton runId={runId} />}
        </div>
      </header>

      <div className="run-body">
        <TaskTree run={run} selectedId={selectedId} onSelect={selectTask} />
        {openPath ? (
          <FileView
            runId={runId}
            path={openPath}
            file={fileOf(files.files, openPath)}
            onClose={() => setOpenPath(null)}
          />
        ) : (
          <TaskDetail task={run.tasks[selectedId]} isRoot={selectedId === run.rootId} answer={answer} />
        )}
      </div>
      <RunDrawer
        ledger={ledger}
        files={files}
        tasks={run.tasks}
        openPath={openPath}
        onSelectTask={selectTask}
        onOpenFile={setOpenPath}
      />
    </section>
  );
}

// CancelButton asks twice, like the kill button, and an unanswered second ask
// lapses. Success needs no handling here: the run_cancelled event arrives on
// the stream like any other change and takes the button away.
function CancelButton({ runId }) {
  const [confirming, setConfirming] = useState(false);
  const [sent, setSent] = useState(false);
  const [failure, setFailure] = useState('');

  useEffect(() => {
    if (!confirming) return undefined;
    const timer = setTimeout(() => setConfirming(false), 3000);
    return () => clearTimeout(timer);
  }, [confirming]);

  const cancel = async () => {
    if (!confirming) {
      setConfirming(true);
      setFailure('');
      return;
    }
    setConfirming(false);
    setSent(true);
    try {
      await cancelRun(runId);
    } catch (err) {
      setSent(false);
      setFailure(err.message);
    }
  };

  return (
    <div className="cancel-run">
      <button
        type="button"
        className={`cancel-button${confirming ? ' cancel-button-confirm' : ''}`}
        onClick={cancel}
        disabled={sent}
        title="Stops every task in this run. Work already done, such as files written or messages sent, stays done."
      >
        {sent ? 'Cancelling…' : confirming ? 'Click again to cancel' : 'Cancel run'}
      </button>
      {failure && <p className="cancel-error">{failure}</p>}
    </div>
  );
}
