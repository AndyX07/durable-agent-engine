// The coordinator's HTTP API. Errors come back as plain text.
async function read(response) {
  if (!response.ok) {
    const message = (await response.text()).trim();
    throw new Error(message || `HTTP ${response.status}`);
  }
  return response.json();
}

export async function listRuns(signal) {
  const body = await read(await fetch('/runs?limit=30', { signal }));
  return body.runs ?? [];
}

export async function createRun(goal) {
  const response = await fetch('/runs', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ goal }),
  });
  return (await read(response)).run_id;
}

export async function getRun(runId, signal) {
  return read(await fetch(`/runs/${encodeURIComponent(runId)}`, { signal }));
}

export async function getCluster(signal) {
  return read(await fetch('/cluster', { signal }));
}

// getEffects reads the run's side-effect ledger: one row per tool call.
export async function getEffects(runId, signal) {
  const body = await read(await fetch(`/runs/${encodeURIComponent(runId)}/effects`, { signal }));
  return body.effects ?? [];
}

// cancelRun stops a run. Once it returns the run is cancelled; workers still
// running its tasks let go of them at their next heartbeat.
export async function cancelRun(runId) {
  return read(await fetch(`/runs/${encodeURIComponent(runId)}/cancel`, { method: 'POST' }));
}

// killWorker asks the coordinator to kill a worker. 202 means the command was
// sent; the worker's heartbeat stopping is what shows it worked.
export async function killWorker(workerId) {
  const response = await fetch(`/workers/${encodeURIComponent(workerId)}/kill`, { method: 'POST' });
  if (!response.ok) throw new Error((await response.text()).trim() || `HTTP ${response.status}`);
}
