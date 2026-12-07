// A run as the page sees it: a fold over the run's event log, the same log the
// coordinator writes in the transaction of every state change. The page keeps
// no state of its own that the log could contradict; reloading rebuilds it
// exactly. Token chunks ride alongside the log but are never stored or
// replayed, so the text of a turn is best effort and the rest is not.

export function initialRun(runId) {
  return {
    runId,
    lastSeq: 0,
    goal: '',
    status: 'active', // active | completed | failed | cancelled
    rootId: null,
    tasks: {}, // id -> task
    workers: [], // every worker that has claimed a task, in first-seen order
    tokens: 0,
    caughtUp: false, // the replayed history has been applied at least once
  };
}

function blankTask(id) {
  return {
    id,
    parentId: null,
    prompt: '',
    tier: '',
    status: 'pending', // pending | running | blocked | completed | dead | cancelled
    attempt: 0,
    workerId: null, // the worker holding it now, or the one that finished it
    journaledSteps: 0, // steps the current claim replays from the journal
    children: [],
    tokens: 0,
    tools: 0,
    error: '',
    result: '', // its answer, from task_completed; unlike streamed text, it survives a reload
    // Joined partway through the current turn: the start of its text was
    // streamed before this page was listening, and chunks are never replayed.
    midTurn: false,
    timeline: [], // what happened to it, oldest first, for the detail panel
  };
}

// classify says what to do with a state event given the last one applied.
// The coordinator numbers each run's events without gaps, so anything other
// than the next number is either a repeat or a sign something was missed.
export function classify(lastSeq, seq) {
  if (seq <= lastSeq) return 'repeat';
  return seq === lastSeq + 1 ? 'next' : 'gap';
}

export function runReducer(state, action) {
  switch (action.type) {
    case 'event':
      return applyEvent(state, action.event);
    case 'token':
      return applyToken(state, action.token);
    case 'caught_up':
      return joinMidTurn(state);
    default:
      return state;
  }
}

export function applyEvent(state, event) {
  if (event.seq <= state.lastSeq) return state; // a repeat changes nothing
  const p = event.payload ?? {};
  const id = p.task_id;
  let next = { ...state, lastSeq: event.seq, tokens: state.tokens + (Number(p.tokens) || 0) };

  switch (event.type) {
    case 'run_submitted':
      next = { ...next, goal: p.goal ?? '', rootId: id };
      return update(next, id, (task) => ({ ...task, prompt: p.goal ?? '', tier: p.model_tier ?? '' }));

    case 'task_created':
      next = update(next, id, (task) => ({ ...task, parentId: p.parent_id, prompt: p.prompt ?? '', tier: p.model_tier ?? '' }));
      return update(next, p.parent_id, (parent) =>
        parent.children.includes(id) ? parent : { ...parent, children: [...parent.children, id] },
      );

    case 'task_started':
      if (p.worker_id && !next.workers.includes(p.worker_id)) next = { ...next, workers: [...next.workers, p.worker_id] };
      return update(next, id, (task) => ({
        ...task,
        status: 'running',
        workerId: p.worker_id ?? null,
        attempt: p.attempt ?? task.attempt,
        journaledSteps: p.journaled_steps ?? 0,
        midTurn: false, // a new claim starts a new turn, which this page sees from its start
        timeline: [...task.timeline, { kind: 'claimed', worker: p.worker_id, attempt: p.attempt ?? 0, journaled: p.journaled_steps ?? 0 }],
      }));

    case 'tool_called':
      // A tool runs between two model turns, so the next turn's text will
      // arrive whole even if this one's did not.
      return update(next, id, (task) => ({
        ...task,
        tools: task.tools + 1,
        midTurn: false,
        timeline: [...task.timeline, { kind: 'tool', tool: p.tool, step: p.seq, reclaimed: Boolean(p.reclaimed) }],
      }));

    case 'task_spawned':
      return update(next, id, (task) => ({
        ...settle(task, p),
        status: 'blocked',
        timeline: [...task.timeline, { kind: 'spawned', children: p.children ?? 0 }],
      }));

    case 'task_unblocked':
      return update(next, id, (task) => ({
        ...task,
        status: 'pending',
        workerId: null,
        midTurn: false,
        timeline: [...task.timeline, { kind: 'resumed' }],
      }));

    case 'task_retried':
      return update(next, id, (task) => ({
        ...settle(task, p),
        status: 'pending',
        workerId: null,
        attempt: p.next_attempt ?? task.attempt + 1,
        timeline: [...task.timeline, { kind: 'retried', reason: p.reason ?? 'attempt_failed', error: p.error ?? '', next: p.next_attempt }],
      }));

    case 'task_completed':
      return update(next, id, (task) => ({
        ...settle(task, p),
        status: 'completed',
        result: p.result ?? task.result, // events written before answers were logged have none
        timeline: [...task.timeline, { kind: 'completed' }],
      }));

    case 'task_dead':
      return update(next, id, (task) => ({
        ...settle(task, p),
        status: 'dead',
        error: p.error ?? '',
        timeline: [...task.timeline, { kind: 'dead', error: p.error ?? '' }],
      }));

    case 'task_cancelled':
      // A running task's worker has not stopped yet: it finds out at its next
      // heartbeat. The lease is gone already, so the node is no longer its.
      return update(next, id, (task) => ({
        ...task,
        status: 'cancelled',
        workerId: null,
        midTurn: false,
        timeline: [...task.timeline, { kind: 'cancelled', was: task.status, worker: task.workerId }],
      }));

    case 'task_replayed': {
      // A manual replay deletes the task's subtree and starts it over with an
      // empty journal, so the tree loses those nodes too.
      next = removeDescendants(next, id);
      if (id === next.rootId) next = { ...next, status: 'active' };
      return update(next, id, (task) => ({
        ...task,
        status: 'pending',
        attempt: 0,
        workerId: null,
        journaledSteps: 0,
        children: [],
        error: '',
        result: '',
        midTurn: false,
        timeline: [...task.timeline, { kind: 'replayed' }],
      }));
    }

    case 'run_completed':
      return { ...next, status: 'completed' };
    case 'run_failed':
      return { ...next, status: 'failed' };
    case 'run_cancelled':
      return { ...next, status: 'cancelled' };
    default:
      return next; // an event type this page does not draw still moves the cursor
  }
}

// settle records what a finished pass cost.
function settle(task, payload) {
  return { ...task, tokens: task.tokens + (Number(payload.tokens) || 0), midTurn: false };
}

export function isFinished(task) {
  return task.status === 'completed' || task.status === 'dead' || task.status === 'cancelled';
}

export function applyToken(state, token) {
  const task = state.tasks[token.task_id];
  // A chunk for a turn this page joined partway through would render a
  // truncated turn, so it is dropped until the next turn starts. So is one
  // for a finished task: a cancelled task's worker streams on until its next
  // heartbeat tells it to stop.
  if (!task || task.midTurn || !token.chunk || isFinished(task)) return state;
  const last = task.timeline[task.timeline.length - 1];
  const timeline =
    last?.kind === 'text'
      ? [...task.timeline.slice(0, -1), { kind: 'text', text: last.text + token.chunk }]
      : [...task.timeline, { kind: 'text', text: token.chunk }];
  return { ...state, tasks: { ...state.tasks, [task.id]: { ...task, timeline } } };
}

// joinMidTurn runs when the stream says replayed history has ended. Any task
// running at that moment is somewhere inside a turn whose opening chunks were
// sent before this connection existed.
export function joinMidTurn(state) {
  let tasks = state.tasks;
  for (const task of Object.values(state.tasks)) {
    if (task.status === 'running' && !task.midTurn) {
      tasks = { ...tasks, [task.id]: { ...task, midTurn: true, timeline: [...task.timeline, { kind: 'missed' }] } };
    }
  }
  return { ...state, tasks, caughtUp: true };
}

function update(state, id, change) {
  if (!id) return state;
  const task = state.tasks[id] ?? blankTask(id);
  return { ...state, tasks: { ...state.tasks, [id]: change(task) } };
}

function removeDescendants(state, id) {
  const tasks = { ...state.tasks };
  const stack = [...(tasks[id]?.children ?? [])];
  while (stack.length > 0) {
    const child = stack.pop();
    stack.push(...(tasks[child]?.children ?? []));
    delete tasks[child];
  }
  return { ...state, tasks };
}

// liveText is the end of whatever the task's current turn has streamed.
export function liveText(task) {
  const last = task.timeline[task.timeline.length - 1];
  return last?.kind === 'text' ? last.text : '';
}
