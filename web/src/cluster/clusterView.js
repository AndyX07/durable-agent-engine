// Pure helpers for the cluster panel, kept apart from React so they are
// tested directly.

// The workers table keeps every worker ID that ever registered. The panel
// shows the ones that matter now: alive, still holding a lease, or gone only
// recently enough that their absence is news.
export const RECENT_MS = 5 * 60 * 1000;

export function visibleWorkers(workers, now = Date.now()) {
  const shown = [];
  let hidden = 0;
  for (const worker of workers ?? []) {
    const silentFor = now - new Date(worker.last_heartbeat).getTime();
    if (worker.alive || (worker.tasks?.length ?? 0) > 0 || silentFor < RECENT_MS) shown.push(worker);
    else hidden += 1;
  }
  return { shown, hidden };
}

const QUEUE_NAMES = {
  'tasks.flash': 'flash tasks',
  'tasks.pro': 'pro tasks',
  results: 'outcomes',
  'tasks.dead': 'dead tasks',
  'results.dead': 'dead outcomes',
};

// queueRows orders the queues work flows through first, dead letters last.
export function queueRows(queues) {
  return Object.keys(QUEUE_NAMES)
    .filter((name) => queues?.[name])
    .map((name) => ({ name, label: QUEUE_NAMES[name], dead: name.endsWith('.dead'), ...queues[name] }));
}

// queueSummary boils the queues down to what the cluster bar shows: tasks
// waiting for a worker, outcomes waiting for the coordinator, and dead
// letters. detail lists every queue, for a tooltip.
export function queueSummary(queues) {
  const rows = queueRows(queues);
  const total = (keep) => rows.filter(keep).reduce((sum, queue) => sum + queue.ready, 0);
  return {
    waiting: total((queue) => queue.name.startsWith('tasks.') && !queue.dead),
    outcomes: total((queue) => queue.name === 'results'),
    dead: total((queue) => queue.dead),
    detail: rows.map((queue) => `${queue.label}: ${queue.ready}`).join('\n'),
  };
}

export function silence(lastHeartbeat, now = Date.now()) {
  const seconds = Math.max(0, Math.round((now - new Date(lastHeartbeat).getTime()) / 1000));
  if (seconds < 60) return `${seconds}s`;
  if (seconds < 3600) return `${Math.round(seconds / 60)}m`;
  return `${Math.round(seconds / 3600)}h`;
}
