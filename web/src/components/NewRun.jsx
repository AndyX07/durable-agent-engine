import { useState } from 'react';
import { createRun } from '../api.js';

export default function NewRun({ onCreated }) {
  const [goal, setGoal] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');

  const submit = async (event) => {
    event.preventDefault();
    if (!goal.trim()) return;
    setBusy(true);
    setError('');
    try {
      const runId = await createRun(goal.trim());
      setGoal('');
      onCreated(runId);
    } catch (err) {
      setError(err.message);
    } finally {
      setBusy(false);
    }
  };

  return (
    <form className="new-run" onSubmit={submit}>
      <label htmlFor="goal">New run</label>
      <textarea
        id="goal"
        rows={3}
        value={goal}
        placeholder="What should the agent do?"
        onChange={(event) => setGoal(event.target.value)}
        onKeyDown={(event) => {
          if (event.key === 'Enter' && (event.metaKey || event.ctrlKey)) submit(event);
        }}
      />
      {error && <p className="form-error">{error}</p>}
      <button type="submit" disabled={busy || !goal.trim()}>
        {busy ? 'Starting…' : 'Start run'}
      </button>
    </form>
  );
}
