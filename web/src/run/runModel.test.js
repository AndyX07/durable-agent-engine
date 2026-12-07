import { describe, expect, it } from 'vitest';
import { classify, initialRun, liveText, runReducer } from './runModel.js';
import { taskLabel } from './labels.js';
import { workerColor } from './workers.js';

// fold applies events numbered from 1, the way the stream delivers them.
function fold(events, state = initialRun('run')) {
  let seq = state.lastSeq;
  return events.reduce((current, [type, payload]) => {
    seq += 1;
    return runReducer(current, { type: 'event', event: { seq, type, payload } });
  }, state);
}

const token = (state, taskId, chunk) => runReducer(state, { type: 'token', token: { task_id: taskId, chunk } });
const caughtUp = (state) => runReducer(state, { type: 'caught_up' });

const spawnedRun = () =>
  fold([
    ['run_submitted', { task_id: 'root', goal: 'Research X', model_tier: 'pro' }],
    ['task_started', { task_id: 'root', worker_id: 'worker-1', attempt: 0, journaled_steps: 0 }],
    ['task_spawned', { task_id: 'root', attempt: 0, children: 2, tokens: 15 }],
    ['task_created', { task_id: 'a', parent_id: 'root', child_index: 0, prompt: 'Read the notes', model_tier: 'flash' }],
    ['task_created', { task_id: 'b', parent_id: 'root', child_index: 1, prompt: 'Write the summary', model_tier: 'flash' }],
  ]);

describe('the run fold', () => {
  it('builds the tree from the event log', () => {
    const run = spawnedRun();
    expect(run.rootId).toBe('root');
    expect(run.goal).toBe('Research X');
    expect(run.tasks.root).toMatchObject({ status: 'blocked', children: ['a', 'b'], workerId: 'worker-1', tier: 'pro' });
    expect(run.tasks.a).toMatchObject({ status: 'pending', parentId: 'root', prompt: 'Read the notes', tier: 'flash' });
    expect(run.tokens).toBe(15);
    expect(run.lastSeq).toBe(5);
  });

  it('ignores an event it has already applied', () => {
    const run = spawnedRun();
    const again = runReducer(run, { type: 'event', event: { seq: 3, type: 'task_completed', payload: { task_id: 'root' } } });
    expect(again).toBe(run);
  });

  it('follows a task to another worker after its lease expires', () => {
    let run = fold([['task_started', { task_id: 'a', worker_id: 'worker-2', attempt: 0, journaled_steps: 0 }]], spawnedRun());
    expect(run.tasks.a).toMatchObject({ status: 'running', workerId: 'worker-2' });

    run = fold([['task_retried', { task_id: 'a', attempt: 0, next_attempt: 1, reason: 'lease_expired' }]], run);
    expect(run.tasks.a).toMatchObject({ status: 'pending', workerId: null, attempt: 1 });

    run = fold([['task_started', { task_id: 'a', worker_id: 'worker-3', attempt: 1, journaled_steps: 2 }]], run);
    expect(run.tasks.a).toMatchObject({ status: 'running', workerId: 'worker-3', attempt: 1, journaledSteps: 2 });
    expect(run.tasks.a.timeline.map((entry) => entry.kind)).toEqual(['claimed', 'retried', 'claimed']);
    expect(run.tasks.a.timeline[1]).toMatchObject({ reason: 'lease_expired', next: 1 });
    expect(run.workers).toEqual(['worker-1', 'worker-2', 'worker-3']);
  });

  it('resumes a parent after fan-in and finishes the run', () => {
    let run = fold(
      [
        ['task_started', { task_id: 'a', worker_id: 'worker-2', attempt: 0 }],
        ['task_completed', { task_id: 'a', attempt: 0, tokens: 10 }],
        ['task_started', { task_id: 'b', worker_id: 'worker-3', attempt: 0 }],
        ['task_completed', { task_id: 'b', attempt: 0, tokens: 12 }],
        ['task_unblocked', { task_id: 'root' }],
        ['task_started', { task_id: 'root', worker_id: 'worker-4', attempt: 0, journaled_steps: 2 }],
        ['task_completed', { task_id: 'root', attempt: 0, tokens: 20 }],
        ['run_completed', { task_id: 'root' }],
      ],
      spawnedRun(),
    );
    expect(run.status).toBe('completed');
    expect(run.tasks.root).toMatchObject({ status: 'completed', workerId: 'worker-4', journaledSteps: 2 });
    expect(run.tasks.a.workerId).toBe('worker-2'); // keeps the colour of the worker that finished it
    expect(run.tokens).toBe(15 + 10 + 12 + 20);
  });

  it('removes the subtree of a task replayed by hand', () => {
    let run = fold(
      [
        ['task_dead', { task_id: 'root', attempt: 2, error: 'gave up' }],
        ['run_failed', { task_id: 'root' }],
        ['task_replayed', { task_id: 'root' }],
      ],
      spawnedRun(),
    );
    expect(run.status).toBe('active');
    expect(run.tasks.root).toMatchObject({ status: 'pending', attempt: 0, children: [], error: '' });
    expect(run.tasks.a).toBeUndefined();
    expect(run.tasks.b).toBeUndefined();
  });

  it("keeps every task's answer from the log, so a reload still shows it", () => {
    const events = [
      ['task_started', { task_id: 'a', worker_id: 'worker-2', attempt: 0, journaled_steps: 0 }],
      ['task_completed', { task_id: 'a', attempt: 0, tokens: 5, result: 'The notes say three things.' }],
    ];
    // A reload is the same fold over the same log, from an empty page.
    const reloaded = fold(events, spawnedRun());
    expect(reloaded.tasks.a.result).toBe('The notes say three things.');

    const replayed = fold([['task_replayed', { task_id: 'a' }]], reloaded);
    expect(replayed.tasks.a.result).toBe('', 'starting over by hand clears the old answer');
  });

  it('cancels every unfinished task with the run, children first', () => {
    const run = fold(
      [
        ['task_started', { task_id: 'a', worker_id: 'worker-2', attempt: 0, journaled_steps: 0 }],
        ['task_cancelled', { task_id: 'b', attempt: 0 }],
        ['task_cancelled', { task_id: 'a', attempt: 0 }],
        ['task_cancelled', { task_id: 'root', attempt: 0 }],
        ['run_cancelled', { tasks: 3 }],
      ],
      spawnedRun(),
    );
    expect(run.status).toBe('cancelled');
    expect(Object.values(run.tasks).every((task) => task.status === 'cancelled')).toBe(true);
    // The lease went with the cancel, so the node is no longer the worker's,
    // but the timeline says who was running it.
    expect(run.tasks.a.workerId).toBeNull();
    expect(run.tasks.a.timeline.at(-1)).toEqual({ kind: 'cancelled', was: 'running', worker: 'worker-2' });
    expect(run.tasks.b.timeline.at(-1)).toEqual({ kind: 'cancelled', was: 'pending', worker: null });
    expect(run.tasks.root.timeline.at(-1)).toMatchObject({ kind: 'cancelled', was: 'blocked' });
  });
});

describe('streamed text', () => {
  const running = () => fold([['task_started', { task_id: 'a', worker_id: 'worker-2', attempt: 0 }]], spawnedRun());

  it('appends chunks to the turn in progress', () => {
    let run = token(running(), 'a', 'Hello ');
    run = token(run, 'a', 'world');
    expect(liveText(run.tasks.a)).toBe('Hello world');
  });

  it('shows a task joined mid-turn as still working instead of a truncated turn', () => {
    let run = caughtUp(running()); // the page arrived while the turn was under way
    expect(run.tasks.a.midTurn).toBe(true);
    expect(run.tasks.a.timeline.at(-1)).toEqual({ kind: 'missed' });

    run = token(run, 'a', 'end of a sentence');
    expect(liveText(run.tasks.a)).toBe(''); // dropped: it would be a truncated turn

    run = fold([['tool_called', { task_id: 'a', seq: 1, tool: 'write_file', reclaimed: false }]], run);
    run = token(run, 'a', 'Next turn');
    expect(run.tasks.a.midTurn).toBe(false);
    expect(liveText(run.tasks.a)).toBe('Next turn'); // the next turn arrives whole
  });

  it('drops what a cancelled task streams before its worker finds out', () => {
    let run = token(running(), 'a', 'Reading ');
    run = fold([['task_cancelled', { task_id: 'a', attempt: 0 }]], run);
    expect(token(run, 'a', 'the notes')).toBe(run);
  });

  it('only marks tasks that were running when history ended', () => {
    const run = caughtUp(running());
    expect(run.tasks.b.midTurn).toBe(false);
    expect(run.tasks.root.midTurn).toBe(false);
  });
});

describe('the stream cursor', () => {
  it('applies the next event, skips repeats, and flags a gap', () => {
    expect(classify(4, 5)).toBe('next');
    expect(classify(4, 4)).toBe('repeat');
    expect(classify(4, 2)).toBe('repeat');
    expect(classify(4, 6)).toBe('gap');
  });
});

describe('labels and colours', () => {
  it('names scripted tasks by their label', () => {
    expect(taskLabel('playbook:{"label":"Summarise","turns":[]}')).toBe('Summarise');
    expect(taskLabel('playbook:{"turns":[]}')).toBe('Scripted task');
    expect(taskLabel('playbook:{not json')).toBe('Scripted task');
    expect(taskLabel('Research X\nwith details')).toBe('Research X');
  });

  it('gives each worker one stable colour', () => {
    expect(workerColor('worker-2')).toBe(workerColor('worker-2'));
    expect(workerColor('worker-1')).not.toBe(workerColor('worker-2'));
    expect(workerColor(null)).toBeNull();
  });
});
