import { useCallback, useEffect, useState } from 'react';
import NewRun from './components/NewRun.jsx';
import RunList from './components/RunList.jsx';
import RunView from './components/RunView.jsx';
import ClusterPanel from './cluster/ClusterPanel.jsx';
import { useCluster } from './cluster/useCluster.js';

// The selected run lives in the URL hash (#/runs/<id>), so a reload or a
// shared link opens the same run.
function readRunId() {
  const match = /^#\/runs\/([0-9a-f-]+)$/i.exec(window.location.hash);
  return match ? match[1] : null;
}

export default function App() {
  const [runId, setRunId] = useState(readRunId);
  const [refreshKey, setRefreshKey] = useState(0);
  const cluster = useCluster();

  useEffect(() => {
    const onChange = () => setRunId(readRunId());
    window.addEventListener('hashchange', onChange);
    return () => window.removeEventListener('hashchange', onChange);
  }, []);

  const select = useCallback((id) => {
    window.location.hash = `#/runs/${id}`;
  }, []);

  const created = useCallback(
    (id) => {
      setRefreshKey((key) => key + 1);
      select(id);
    },
    [select],
  );

  return (
    <div className="app">
      <header className="topbar">
        <span className="brand">Durable Agent Engine</span>
        <span className="tagline">Every task survives its worker.</span>
      </header>
      <aside className="sidebar">
        <NewRun onCreated={created} />
        <RunList selectedId={runId} onSelect={select} refreshKey={refreshKey} />
      </aside>
      <main className="main">
        {runId ? (
          <RunView key={runId} runId={runId} cluster={cluster} />
        ) : (
          <>
            <ClusterPanel {...cluster} />
            <div className="placeholder">
              <h1>Pick a run</h1>
              <p>Choose a run on the left, or start a new one, to watch its tasks spread across the workers.</p>
            </div>
          </>
        )}
      </main>
    </div>
  );
}
