import { taskLabel } from '../run/labels.js';
import { workerColor } from '../run/workers.js';
import { claimCount, effectLabel, effectNote, effectState } from '../run/effects.js';
import { count } from '../format.js';
import { StatusIcon } from './icons.jsx';

const stateIcon = { done: 'completed', 'taken-over': 'completed', 'in-progress': 'running', unknown: 'unknown' };

// EffectsPanel lists what the run did to the world: one row per tool call,
// from the ledger the engine dedupes on. Kill workers and the tree above
// churns, with new claims, retries and replayed steps; this list grows only
// when a new call is made. A row whose file is in the run's folder links to it.
export default function EffectsPanel({ effects, error, tasks, filePaths, onSelectTask, onOpenFile }) {
  const claims = claimCount(tasks);
  const taskCount = Object.keys(tasks).length;

  return (
    <div className="effects">
      {effects?.length > 0 && (
        <p
          className="effects-hint"
          title="One row per tool call, read from the ledger that stops a call running twice. A retry or a replayed step adds a claim to the tree, not a row here."
        >
          {count(effects.length, 'tool call')} from {count(claims, 'claim')} across {count(taskCount, 'task')}. Retries
          add claims, never rows.
        </p>
      )}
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
              hasFile={Boolean(effect.target) && filePaths.has(effect.target)}
              onSelectTask={onSelectTask}
              onOpenFile={onOpenFile}
            />
          ))}
        </ol>
      )}
    </div>
  );
}

function EffectRow({ effect, task, hasFile, onSelectTask, onOpenFile }) {
  const state = effectState(effect);
  const note = effectNote(effect, state);
  return (
    <li className={`effect effect-${state}`}>
      <StatusIcon status={stateIcon[state]} />
      <span className="effect-what">
        <code>{effect.tool}</code>
        {effect.target &&
          (hasFile ? (
            <button type="button" className="link effect-target" onClick={() => onOpenFile(effect.target)}>
              {effect.target}
            </button>
          ) : (
            <span className="effect-target">{effect.target}</span>
          ))}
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
