const PLAYBOOK = 'playbook:';

// taskLabel turns a prompt into a short name. A scripted task's prompt is an
// encoded playbook, which shows its label instead.
export function taskLabel(prompt) {
  if (!prompt) return 'Task';
  if (prompt.startsWith(PLAYBOOK)) {
    try {
      const { label } = JSON.parse(prompt.slice(PLAYBOOK.length));
      if (typeof label === 'string' && label.trim()) return label.trim();
    } catch {
      // not valid JSON: fall through to the generic name
    }
    return 'Scripted task';
  }
  const line = prompt.trim().split('\n')[0];
  return line.length > 90 ? `${line.slice(0, 89)}…` : line;
}

export function isScripted(prompt) {
  return Boolean(prompt?.startsWith(PLAYBOOK));
}
