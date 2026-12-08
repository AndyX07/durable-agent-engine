import { useEffect, useRef, useState } from 'react';
import { isScripted, taskLabel } from '../run/labels.js';
import { workerColor } from '../run/workers.js';
import { count, statusText } from '../format.js';
import { JournalIcon, StatusIcon, ToolIcon } from './icons.jsx';

export default function TaskDetail({ task, isRoot, answer }) {
  const panel = useRef(null);
  const timelineEnd = useRef(null);
  const timelineLength = task?.timeline.length ?? 0;
  const lastText = task?.timeline.at(-1)?.text;
  const running = task?.status === 'running';

  // While a task runs, keep its newest text in view, unless the reader has
  // scrolled up in the panel. A finished task opens at the top.
  useEffect(() => {
    const scroller = panel.current;
    if (!running || !scroller) return;
    if (scroller.scrollHeight - scroller.scrollTop - scroller.clientHeight < 120) {
      timelineEnd.current?.scrollIntoView({ block: 'end' });
    }
  }, [running, timelineLength, lastText]);

  if (!task) return <aside className="detail detail-empty">Select a task to see what happened to it.</aside>;
  const color = workerColor(task.workerId);
  const shownAnswer = task.result || (isRoot ? answer : '');

  return (
    <aside className="detail" aria-label="Task details" ref={panel}>
      <header className="detail-head">
        <h2>
          <StatusIcon status={task.status} /> {taskLabel(task.prompt)}
        </h2>
        <p className="detail-status">
          <span>{statusText[task.status]}</span>
          {task.workerId && (
            <span>
              <span className="swatch" style={{ background: color }} /> {task.workerId}
            </span>
          )}
          {task.attempt > 0 && <span>attempt {task.attempt + 1}</span>}
          {task.tier && <span>{task.tier}</span>}
          <span>{count(task.tokens, 'token')}</span>
        </p>
      </header>

      {task.error && <p className="detail-error">{task.error}</p>}
      {shownAnswer && <Answer key={task.id} text={shownAnswer} />}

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

// Answer shows a long answer's first lines, so the task's history below it
// stays in view, and expands on request.
function Answer({ text }) {
  const [expanded, setExpanded] = useState(false);
  const long = text.length > 480 || text.split('\n').length > 8;
  return (
    <section className="answer">
      <h3>Answer</h3>
      <p className={long && !expanded ? 'answer-clamped' : undefined}>{text}</p>
      {long && (
        <button type="button" className="answer-toggle" onClick={() => setExpanded(!expanded)}>
          {expanded ? 'Show less' : 'Show all'}
        </button>
      )}
    </section>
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
        <li
          className="tl tl-missed"
          title="This turn started streaming before the page was listening, and streamed text is never replayed."
        >
          Joined mid-turn; its text resumes at the next turn.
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
