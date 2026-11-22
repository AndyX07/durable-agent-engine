import { describe, expect, it } from 'vitest';
import { claimCount, effectNote, effectState } from './effects.js';

const effect = (fields) => ({
  task_id: 't',
  step: 1,
  tool: 'write_file',
  worker: 'worker-2',
  done: false,
  taken_over: false,
  stale: false,
  ...fields,
});

describe('ledger rows', () => {
  it('says what happened to each call', () => {
    expect(effectState(effect({ done: true }))).toBe('done');
    expect(effectState(effect({ done: true, taken_over: true }))).toBe('taken-over');
    expect(effectState(effect({}))).toBe('in-progress');
    expect(effectState(effect({ stale: true }))).toBe('unknown');
  });

  it('explains a call that was taken over instead of hiding it', () => {
    expect(effectNote(effect({ done: true, taken_over: true }))).toContain('worker-2 ran it again');
    expect(effectNote(effect({ done: true }))).toBe('');
  });

  it('counts every claim in the tree, retries and resumes included', () => {
    const tasks = {
      root: { timeline: [{ kind: 'claimed' }, { kind: 'spawned' }, { kind: 'resumed' }, { kind: 'claimed' }] },
      child: { timeline: [{ kind: 'claimed' }, { kind: 'retried' }, { kind: 'claimed' }] },
    };
    expect(claimCount(tasks)).toBe(4);
  });
});
