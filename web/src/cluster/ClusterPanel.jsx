import { useEffect, useState } from 'react';
import { killWorker } from '../api.js';
import { taskLabel } from '../run/labels.js';
import { workerColor } from '../run/workers.js';
import { queueSummary, silence, visibleWorkers } from './clusterView.js';

// ClusterPanel is one slim bar of what the coordinator reports about the
// cluster: a chip per worker saying what it holds, then queue depth, dead
// letters (only when there are any) and model-call permits. When the
// coordinator runs with DEV_CONTROLS, each live worker's chip has a Kill button.
//
// tasks (the open run's tasks, if any) names the tasks it can, and onSelectTask
// jumps to one of them in the tree.
export default function ClusterPanel({ cluster, error, refresh, runId, tasks, onSelectTask }) {
  if (!cluster) {
    return <section className="cluster cluster-loading">{error || 'Reading the cluster…'}</section>;
  }
  const { shown, hidden } = visibleWorkers(cluster.workers);
  const unavailable = cluster.unavailable ?? {};
  const queues = queueSummary(cluster.queues);
  const permits = Object.entries(cluster.semaphores ?? {});

  return (
    <section className="cluster" aria-label="Cluster">
      <ul className="cluster-workers" aria-label="Workers">
        {shown.map((worker) => (
          <WorkerChip
            key={worker.id}
            worker={worker}
            canKill={cluster.dev_controls}
            onKilled={refresh}
            runId={runId}
            tasks={tasks}
            onSelectTask={onSelectTask}
          />
        ))}
        {shown.length === 0 && <li className="muted">No workers have reported in.</li>}
        {hidden > 0 && (
          <li
            className="cluster-hidden"
            title={`${hidden} ${hidden === 1 ? 'worker has' : 'workers have'} not reported in for over five minutes and ${hidden === 1 ? 'holds' : 'hold'} no tasks, so ${hidden === 1 ? "it isn't" : "they aren't"} shown.`}
          >
            {hidden} offline
          </li>
        )}
      </ul>

      <dl className="cluster-stats">
        <div title={unavailable.queues ? unavailable.queues : queues.detail}>
          <dt>Queued</dt>
          <dd className={unavailable.queues ? 'stat-down' : undefined}>
            {unavailable.queues ? 'RabbitMQ unreachable' : queues.waiting}
          </dd>
        </div>
        {!unavailable.queues && queues.outcomes > 0 && (
          <div title="Outcomes waiting for the coordinator to apply them">
            <dt>Outcomes</dt>
            <dd>{queues.outcomes}</dd>
          </div>
        )}
        {!unavailable.queues && queues.dead > 0 && (
          <div className="stat-warn" title={`Messages set aside because they should never have existed:\n${queues.detail}`}>
            <dt>Dead letters</dt>
            <dd>{queues.dead}</dd>
          </div>
        )}
        <div title="Model calls in progress, out of each tier's limit">
          <dt>Model calls</dt>
          <dd className={unavailable.semaphores ? 'stat-down' : undefined}>
            {unavailable.semaphores
              ? 'Redis unreachable'
              : permits.map(([tier, usage]) => `${usage.held}/${usage.limit} ${tier}`).join(' · ')}
          </dd>
        </div>
      </dl>
      {error && <p className="cluster-down">{error}: showing the last answer</p>}
    </section>
  );
}

function WorkerChip({ worker, canKill, onKilled, runId, tasks, onSelectTask }) {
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

  const held = worker.tasks ?? [];
  const first = held[0];
  const known = first && first.run_id === runId ? tasks?.[first.task_id] : null;
  const state = worker.alive ? '' : `silent ${silence(worker.last_heartbeat)}`;

  return (
    <li
      className={`chip${worker.alive ? '' : ' chip-dead'}`}
      style={{ '--worker': workerColor(worker.id) }}
      title={chipTitle(worker, held, killedAt)}
    >
      <span className="chip-dot" aria-hidden="true" />
      <span className="chip-name">{worker.id}</span>
      <span className="chip-doing">
        {state && <span className="chip-state">{state}</span>}
        {!first && <span className="muted">{worker.alive ? 'idle' : 'holds nothing'}</span>}
        {first &&
          (known ? (
            <button type="button" className="link" onClick={() => onSelectTask?.(first.task_id)}>
              {taskLabel(known.prompt)}
            </button>
          ) : (
            <a className="link" href={`#/runs/${first.run_id}`}>
              another run
            </a>
          ))}
        {first?.attempt > 0 && <span className="badge badge-attempt">attempt {first.attempt + 1}</span>}
        {held.length > 1 && <span className="muted">+{held.length - 1}</span>}
      </span>
      {killedAt > 0 && <span className="chip-note">kill sent</span>}
      {failure && (
        <span className="chip-note chip-error" title={failure}>
          kill failed
        </span>
      )}
      {canKill && worker.alive && (
        <button
          type="button"
          className={`kill${confirming ? ' kill-confirm' : ''}`}
          onClick={kill}
          aria-label={confirming ? `Click again to kill ${worker.id}` : `Kill ${worker.id}`}
        >
          {confirming ? 'Confirm' : 'Kill'}
        </button>
      )}
    </li>
  );
}

// chipTitle says in full what the chip abbreviates.
function chipTitle(worker, held, killedAt) {
  const lines = [`${worker.id}: ${worker.alive ? 'alive' : `silent for ${silence(worker.last_heartbeat)}`}`];
  if (held.length === 0) lines.push(worker.alive ? 'Idle' : 'Holds nothing');
  if (!worker.alive && held.length > 0) lines.push('Still holds a lease; its task goes back to the queue when it expires.');
  if (killedAt) lines.push('Kill sent. Its task returns to the queue once the lease expires.');
  return lines.join('\n');
}
