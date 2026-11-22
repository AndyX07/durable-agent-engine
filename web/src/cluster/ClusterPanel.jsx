import { useEffect, useState } from 'react';
import { killWorker } from '../api.js';
import { taskLabel } from '../run/labels.js';
import { workerColor } from '../run/workers.js';
import { queueRows, silence, visibleWorkers } from './clusterView.js';

// ClusterPanel shows what the coordinator reports about the cluster: workers
// and the tasks they hold, queue depths, and model-call permits. When the
// coordinator runs with DEV_CONTROLS, each live worker gets a kill button.
//
// tasks (the open run's tasks, if any) names the tasks it can, and onSelectTask
// jumps to one of them in the tree.
export default function ClusterPanel({ cluster, error, refresh, runId, tasks, onSelectTask }) {
  if (!cluster) {
    return <section className="cluster cluster-loading">{error || 'Reading the cluster…'}</section>;
  }
  const { shown, hidden } = visibleWorkers(cluster.workers);
  const queues = queueRows(cluster.queues);
  const unavailable = cluster.unavailable ?? {};

  return (
    <section className="cluster" aria-label="Cluster">
      <div className="cluster-workers">
        {shown.map((worker) => (
          <WorkerCard
            key={worker.id}
            worker={worker}
            canKill={cluster.dev_controls}
            onKilled={refresh}
            runId={runId}
            tasks={tasks}
            onSelectTask={onSelectTask}
          />
        ))}
        {shown.length === 0 && <p className="muted">No workers have reported in.</p>}
        {hidden > 0 && (
          <p className="cluster-hidden" title="Workers silent for over five minutes and holding nothing">
            +{hidden} long gone
          </p>
        )}
      </div>

      <div className="cluster-side">
        <div className="cluster-group">
          <h3>Queues</h3>
          {unavailable.queues ? (
            <p className="cluster-down">RabbitMQ unreachable</p>
          ) : (
            <ul className="queues">
              {queues.map((queue) => (
                <li key={queue.name} className={queue.dead && queue.ready > 0 ? 'queue-dead' : ''} title={queue.name}>
                  <span>{queue.label}</span>
                  <strong>{queue.ready}</strong>
                </li>
              ))}
            </ul>
          )}
        </div>
        <div className="cluster-group">
          <h3>Model calls</h3>
          {unavailable.semaphores ? (
            <p className="cluster-down" title={unavailable.semaphores}>
              Redis unreachable: workers limit locally
            </p>
          ) : (
            Object.entries(cluster.semaphores ?? {}).map(([tier, usage]) => (
              <div key={tier} className="permits" title={`${usage.held} of ${usage.limit} ${tier} permits in use`}>
                <span>{tier}</span>
                <meter min={0} max={usage.limit} value={usage.held} />
                <span className="mono">
                  {usage.held}/{usage.limit}
                </span>
              </div>
            ))
          )}
        </div>
        {error && <p className="cluster-down">{error}: showing the last answer</p>}
      </div>
    </section>
  );
}

function WorkerCard({ worker, canKill, onKilled, runId, tasks, onSelectTask }) {
  const [confirming, setConfirming] = useState(false);
  const [killedAt, setKilledAt] = useState(0);
  const [failure, setFailure] = useState('');

  // An unanswered confirmation lapses, so a later stray click cannot kill.
  useEffect(() => {
    if (!confirming) return undefined;
    const timer = setTimeout(() => setConfirming(false), 3000);
    return () => clearTimeout(timer);
  }, [confirming]);

  useEffect(() => {
    if (!killedAt) return undefined;
    const timer = setTimeout(() => setKilledAt(0), 8000);
    return () => clearTimeout(timer);
  }, [killedAt]);

  const kill = async () => {
    if (!confirming) {
      setConfirming(true);
      return;
    }
    setConfirming(false);
    setFailure('');
    try {
      await killWorker(worker.id);
      setKilledAt(Date.now());
      onKilled();
    } catch (err) {
      setFailure(err.message);
    }
  };

  return (
    <article className={`worker${worker.alive ? '' : ' worker-dead'}`} style={{ '--worker': workerColor(worker.id) }}>
      <header className="worker-head">
        <span className="worker-name">{worker.id}</span>
        <span className={`worker-state ${worker.alive ? 'up' : 'down'}`}>
          {worker.alive ? 'alive' : `silent ${silence(worker.last_heartbeat)}`}
        </span>
      </header>

      <ul className="worker-tasks">
        {(worker.tasks ?? []).map((held) => {
          const known = held.run_id === runId ? tasks?.[held.task_id] : null;
          return (
            <li key={held.task_id}>
              {known ? (
                <button type="button" className="link" onClick={() => onSelectTask?.(held.task_id)}>
                  {taskLabel(known.prompt)}
                </button>
              ) : (
                <a className="link" href={`#/runs/${held.run_id}`}>
                  task in run {held.run_id.slice(0, 8)}
                </a>
              )}
              {held.attempt > 0 && <span className="badge badge-attempt">attempt {held.attempt + 1}</span>}
            </li>
          );
        })}
        {(worker.tasks ?? []).length === 0 && <li className="muted">{worker.alive ? 'idle' : 'holds nothing'}</li>}
      </ul>

      {!worker.alive && (worker.tasks ?? []).length > 0 && (
        <p className="worker-note">Still holds the lease; the task goes back to the queue when it expires.</p>
      )}
      {killedAt > 0 && <p className="worker-note">Kill sent. Its task returns to the queue once the lease expires.</p>}
      {failure && <p className="worker-note worker-error">{failure}</p>}

      {canKill && worker.alive && (
        <button
          type="button"
          className={`kill${confirming ? ' kill-confirm' : ''}`}
          onClick={kill}
          aria-label={confirming ? `Click again to kill ${worker.id}` : `Kill ${worker.id}`}
        >
          {confirming ? 'Click again to kill' : 'Kill'}
        </button>
      )}
    </article>
  );
}
