// The side-effect ledger as the panel shows it. Each row is one tool call,
// read from the table the engine dedupes on, so retries and replays add
// claims to the tree but never rows here.

// effectState sorts a ledger row into what the panel says about it.
export function effectState(effect) {
  if (effect.done) return effect.taken_over ? 'taken-over' : 'done';
  // Unresolved: either its worker is running it now, or the worker stopped
  // mid-call and nobody can tell whether it ran. The coordinator calls it
  // stale by the same threshold the workers use to presume the owner dead.
  return effect.stale ? 'unknown' : 'in-progress';
}

export const effectLabel = {
  done: 'Done',
  'taken-over': 'Done, taken over',
  'in-progress': 'In progress',
  unknown: 'Outcome unknown',
};

// effectNote explains the rows that need explaining: the one case where a
// call may really have run twice, and the case where nobody knows.
export function effectNote(effect, state = effectState(effect)) {
  switch (state) {
    case 'taken-over':
      return `Its first worker stopped partway through. ${effect.tool} is safe to repeat, so ${effect.worker} ran it again: the one way a call can run twice, shown rather than hidden.`;
    case 'unknown':
      return 'Its worker stopped partway through, so whether it ran is unknown. A tool that is safe to repeat is taken over; any other is never run again, and its task gives up instead.';
    default:
      return '';
  }
}

// claimCount is how many times the run's tasks were picked up by a worker:
// first claims, retries and resumes after fan-in alike.
export function claimCount(tasks) {
  let claims = 0;
  for (const task of Object.values(tasks)) {
    for (const entry of task.timeline) if (entry.kind === 'claimed') claims += 1;
  }
  return claims;
}
