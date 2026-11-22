import { taskLabel } from '../run/labels.js';
import { workerColor } from '../run/workers.js';
import { claimCount, effectLabel, effectNote, effectState } from '../run/effects.js';
import { count } from '../format.js';
import { StatusIcon } from './icons.jsx';

const stateIcon = { done: 'completed', 'taken-over': 'completed', 'in-progress': 'running', unknown: 'unknown' };

// EffectsPanel lists what the run did to the world: one row per tool call,
// from the ledger the engine dedupes on. Kill workers and the tree above
// churns, with new claims, retries and replayed steps; this list grows only
// when a new call is made.
export default function EffectsPanel({ effects, error, tasks, onSelectTask }) {
  const claims = claimCount(tasks);
  const taskCount = Object.keys(tasks).length;

  return (
    <details className="effects" open>
      <summary className="effects-head">
        <h2>Side effects</h2>
        {effects && (
          <span className="effects-sub">
            {count(effects.length, 'tool call')} · {count(claims, 'claim')} across {count(taskCount, 'task')}
          </span>
        )}
      </summary>
      <p className="effects-hint">
        One row per tool call, read from the ledger that stops a call running twice. A retry or a replayed step adds a
        claim to the tree, not a row here.
      </p>
      {error && <p className="effects-error">Ledger unavailable: {error}</p>}
      {effects === null && !error && <p className="muted">Reading the ledger…</p>}
      {effects?.length === 0 && <p className="muted">No tool calls yet.</p>}
      {effects?.length > 0 && (
        <ol className="effects-list">
          {effects.map((effect) => (
            <EffectRow
              key={`${effect.task_id}/${effect.step}/${effect.tool}`}
              effect={effect}
              task={tasks[effect.task_id]}
              onSelectTask={onSelectTask}
            />
          ))}
        </ol>
      )}
    </details>
  );
}

function EffectRow({ effect, task, onSelectTask }) {
  const state = effectState(effect);
  const note = effectNote(effect, state);
  return (
    <li className={`effect effect-${state}`}>
      <StatusIcon status={stateIcon[state]} />
      <span className="effect-what">
        <code>{effect.tool}</code>
        {effect.target && <span className="effect-target">{effect.target}</span>}
      </span>
      <button type="button" className="link effect-task" onClick={() => onSelectTask(effect.task_id)}>
        {task ? taskLabel(task.prompt) : 'Task'}
      </button>
      <span className="effect-step">step {effect.step}</span>
      <span className="effect-worker">
        <span className="swatch" style={{ background: workerColor(effect.worker) }} /> {effect.worker}
      </span>
      <span className="effect-state">{effectLabel[state]}</span>
      {note && <p className="effect-note">{note}</p>}
    </li>
  );
}
