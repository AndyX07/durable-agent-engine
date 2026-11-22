import { useMemo } from 'react';
import { layoutTree, NODE } from '../run/layout.js';
import { liveText } from '../run/runModel.js';
import { taskLabel } from '../run/labels.js';
import { workerColor } from '../run/workers.js';
import { JournalIcon, StatusIcon, ToolIcon } from './icons.jsx';

export default function TaskTree({ run, selectedId, onSelect }) {
  const layout = useMemo(() => layoutTree(run), [run]);

  if (layout.nodes.length === 0) {
    return <div className="tree tree-empty">Waiting for the run's first event…</div>;
  }
  return (
    <div className="tree">
      <div className="tree-canvas" style={{ width: layout.width, height: layout.height }}>
        <svg className="tree-edges" width={layout.width} height={layout.height} aria-hidden="true">
          {layout.edges.map((edge) => (
            <path key={`${edge.from}-${edge.to}`} d={edge.path} className={`edge edge-${run.tasks[edge.to].status}`} />
          ))}
        </svg>
        {layout.nodes.map((node) => (
          <TaskNode
            key={node.id}
            task={run.tasks[node.id]}
            x={node.x}
            y={node.y}
            selected={node.id === selectedId}
            onSelect={onSelect}
          />
        ))}
      </div>
    </div>
  );
}

// tail keeps the newest characters of streaming text, which is what changes.
function tail(text, length = 28) {
  const flat = text.replace(/\s+/g, ' ').trim();
  return flat.length > length ? `…${flat.slice(-length)}` : flat;
}

function TaskNode({ task, x, y, selected, onSelect }) {
  const label = taskLabel(task.prompt);
  const color = workerColor(task.workerId);
  const text = task.status === 'running' ? liveText(task) : '';
  return (
    <button
      type="button"
      className={`node node-${task.status}${color ? ' node-assigned' : ''}${selected ? ' node-selected' : ''}`}
      style={{ left: x, top: y, width: NODE.width, height: NODE.height, '--worker': color ?? 'var(--unassigned)' }}
      onClick={() => onSelect(task.id)}
      aria-pressed={selected}
      title={label}
    >
      <span className="node-title">
        <StatusIcon status={task.status} />
        <span className="node-label">{label}</span>
      </span>
      <span className="node-meta">
        {task.workerId ? <span className="node-worker">{task.workerId}</span> : <span>{task.status === 'pending' ? 'unassigned' : ''}</span>}
        <span className="node-tier">{task.tier}</span>
      </span>
      <span className="node-badges">
        {task.attempt > 0 && <span className="badge badge-attempt">attempt {task.attempt + 1}</span>}
        {task.journaledSteps > 0 && (
          <span className="badge badge-journal" title={`${task.journaledSteps} steps replayed from the journal instead of run again`}>
            <JournalIcon /> {task.journaledSteps} replayed
          </span>
        )}
        {task.tools > 0 && (
          <span className="badge">
            <ToolIcon /> {task.tools}
          </span>
        )}
      </span>
      {task.status === 'running' && (
        <span className="node-live">{task.midTurn ? 'still working…' : text ? tail(text) : 'thinking…'}</span>
      )}
    </button>
  );
}
