import { useEffect, useRef } from 'react';
import { isScripted, taskLabel } from '../run/labels.js';
import { workerColor } from '../run/workers.js';
import { statusText } from '../format.js';
import { JournalIcon, StatusIcon, ToolIcon } from './icons.jsx';

export default function TaskDetail({ task, isRoot, answer }) {
  const timelineEnd = useRef(null);
  const timelineLength = task?.timeline.length ?? 0;
  const lastText = task?.timeline.at(-1)?.text;

  // Keep streaming text in view, unless the reader has scrolled up.
  useEffect(() => {
    const end = timelineEnd.current;
    const list = end?.parentElement;
    if (list && list.scrollHeight - list.scrollTop - list.clientHeight < 80) end.scrollIntoView({ block: 'end' });
  }, [timelineLength, lastText]);

  if (!task) return <aside className="detail detail-empty">Select a task to see what happened to it.</aside>;
  const color = workerColor(task.workerId);
  const shownAnswer = task.result || (isRoot ? answer : '');

  return (
    <aside className="detail" aria-label="Task details">
      <header className="detail-head">
        <h2>
          <StatusIcon status={task.status} /> {taskLabel(task.prompt)}
        </h2>
        <p className="detail-status">{statusText[task.status]}</p>
      </header>

      <dl className="facts">
        <div>
          <dt>Worker</dt>
          <dd>
            {task.workerId ? (
              <>
                <span className="swatch" style={{ background: color }} /> {task.workerId}
              </>
            ) : (
              'none'
            )}
          </dd>
        </div>
        <div>
          <dt>Attempt</dt>
          <dd>{task.attempt + 1}</dd>
        </div>
        <div>
          <dt>Tier</dt>
          <dd>{task.tier || '—'}</dd>
        </div>
        <div>
          <dt>Tokens</dt>
          <dd>{task.tokens.toLocaleString()}</dd>
        </div>
      </dl>

      {task.error && <p className="detail-error">{task.error}</p>}
      {shownAnswer && (
        <section className="answer">
          <h3>Answer</h3>
          <p>{shownAnswer}</p>
        </section>
      )}

      <details className="prompt">
        <summary>{isScripted(task.prompt) ? 'Scripted prompt' : 'Prompt'}</summary>
        <pre>{task.prompt}</pre>
      </details>

      <h3 className="timeline-title">What happened</h3>
      <ol className="timeline">
        {task.timeline.length === 0 && <li className="muted">Nothing yet: waiting for a worker to pick it up.</li>}
        {task.timeline.map((entry, index) => (
          <TimelineEntry key={index} entry={entry} />
        ))}
        <li ref={timelineEnd} className="timeline-end" aria-hidden="true" />
      </ol>
    </aside>
  );
}

function TimelineEntry({ entry }) {
  switch (entry.kind) {
    case 'claimed':
      return (
        <li className="tl tl-claimed" style={{ '--worker': workerColor(entry.worker) }}>
          <strong>{entry.worker}</strong> picked it up (attempt {entry.attempt + 1})
          {entry.journaled > 0 && (
            <span className="tl-journal">
              <JournalIcon /> replaying {entry.journaled} {entry.journaled === 1 ? 'step' : 'steps'} from the journal
            </span>
          )}
        </li>
      );
    case 'text':
      return <li className="tl tl-text">{entry.text}</li>;
    case 'tool':
      return (
        <li className="tl tl-tool">
          <ToolIcon /> called <code>{entry.tool}</code>
          {entry.reclaimed && <span className="tl-note"> — taken over from an abandoned claim, as this tool allows</span>}
        </li>
      );
    case 'missed':
      return (
        <li className="tl tl-missed">
          Joined mid-turn: this turn started streaming before the page was listening, and streamed text is never
          replayed. Its text resumes at the next turn.
        </li>
      );
    case 'spawned':
      return <li className="tl">Spawned {entry.children} subtasks and is waiting for them</li>;
    case 'resumed':
      return <li className="tl">Its subtasks finished; queued to resume</li>;
    case 'retried':
      return (
        <li className="tl tl-retried">
          {entry.reason === 'lease_expired'
            ? 'Its worker stopped renewing the lease, so the task was taken back'
            : `The attempt failed${entry.error ? `: ${entry.error}` : ''}`}
          . Queued for attempt {(entry.next ?? 0) + 1}.
        </li>
      );
    case 'completed':
      return <li className="tl tl-completed">Completed</li>;
    case 'dead':
      return <li className="tl tl-dead">Gave up{entry.error ? `: ${entry.error}` : ''}</li>;
    case 'cancelled':
      return <li className="tl tl-cancelled">{cancelledText(entry)}</li>;
    case 'replayed':
      return <li className="tl">Started over by hand with an empty journal</li>;
    default:
      return null;
  }
}

function cancelledText({ was, worker }) {
  switch (was) {
    case 'running':
      return `Cancelled with its run. ${worker ?? 'Its worker'} stops at its next heartbeat and reports nothing; what it already did stays done.`;
    case 'blocked':
      return 'Cancelled with its run while it waited for its subtasks.';
    default:
      return 'Cancelled with its run before a worker picked it up.';
  }
}
