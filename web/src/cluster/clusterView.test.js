import { describe, expect, it } from 'vitest';
import { queueRows, queueSummary, silence, visibleWorkers } from './clusterView.js';

const now = Date.parse('2026-11-21T20:00:00Z');
const ago = (seconds) => new Date(now - seconds * 1000).toISOString();

describe('the cluster panel', () => {
  it('shows live workers, recent losses and lease holders, and hides workers long offline', () => {
    const { shown, hidden } = visibleWorkers(
      [
        { id: 'live', alive: true, last_heartbeat: ago(2), tasks: [] },
        { id: 'just-died', alive: false, last_heartbeat: ago(30), tasks: [] },
        { id: 'dead-holding-a-lease', alive: false, last_heartbeat: ago(3600), tasks: [{ task_id: 't' }] },
        { id: 'from-september', alive: false, last_heartbeat: ago(86400 * 60), tasks: [] },
      ],
      now,
    );
    expect(shown.map((worker) => worker.id)).toEqual(['live', 'just-died', 'dead-holding-a-lease']);
    expect(hidden).toBe(1);
  });

  it('orders queues with dead letters last and marks them', () => {
    const rows = queueRows({
      'tasks.dead': { ready: 2, consumers: 0 },
      results: { ready: 0, consumers: 1 },
      'tasks.flash': { ready: 5, consumers: 3 },
    });
    expect(rows.map((row) => row.name)).toEqual(['tasks.flash', 'results', 'tasks.dead']);
    expect(rows.at(-1)).toMatchObject({ dead: true, ready: 2 });
    expect(queueRows(undefined)).toEqual([]);
  });

  it('says how long a worker has been silent', () => {
    expect(silence(ago(4), now)).toBe('4s');
    expect(silence(ago(150), now)).toBe('3m');
    expect(silence(ago(7200), now)).toBe('2h');
  });

  it('sums the queues into waiting work, waiting outcomes and dead letters', () => {
    const summary = queueSummary({
      'tasks.flash': { ready: 3 },
      'tasks.pro': { ready: 1 },
      results: { ready: 2 },
      'tasks.dead': { ready: 4 },
      'results.dead': { ready: 1 },
    });
    expect(summary).toMatchObject({ waiting: 4, outcomes: 2, dead: 5 });
    expect(summary.detail).toContain('dead tasks: 4');
    expect(queueSummary(undefined)).toMatchObject({ waiting: 0, outcomes: 0, dead: 0 });
  });
});
