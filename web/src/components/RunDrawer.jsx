import { useState } from 'react';
import EffectsPanel from './EffectsPanel.jsx';
import FilesPanel from './FilesPanel.jsx';

// RunDrawer holds what the run produced, under the tree: the side effects it
// had and the files it wrote, one tab at a time. It can be hidden to give the
// tree more room.
export default function RunDrawer({ ledger, files, tasks, openPath, onSelectTask, onOpenFile }) {
  const [tab, setTab] = useState('effects');
  const [open, setOpen] = useState(true);
  const filePaths = new Set((files.files ?? []).map((file) => file.path));
  const tabs = [
    { id: 'effects', label: 'Side effects', count: ledger.effects?.length },
    { id: 'files', label: 'Files', count: files.files?.length },
  ];

  const show = (id) => {
    setTab(id);
    setOpen(true);
  };

  return (
    <section className="drawer" aria-label="What the run produced">
      <div className="drawer-head">
        <div className="tabs" role="tablist">
          {tabs.map(({ id, label, count }) => (
            <button
              key={id}
              type="button"
              role="tab"
              id={`tab-${id}`}
              aria-controls="drawer-panel"
              aria-selected={open && tab === id}
              className="tab"
              onClick={() => show(id)}
            >
              {label}
              {count !== undefined && <span className="tab-count">{count}</span>}
            </button>
          ))}
        </div>
        <button type="button" className="drawer-toggle" aria-expanded={open} onClick={() => setOpen(!open)}>
          {open ? 'Hide' : 'Show'}
        </button>
      </div>
      {open && (
        <div className="drawer-body" role="tabpanel" id="drawer-panel" aria-labelledby={`tab-${tab}`}>
          {tab === 'effects' ? (
            <EffectsPanel
              {...ledger}
              tasks={tasks}
              filePaths={filePaths}
              onSelectTask={onSelectTask}
              onOpenFile={onOpenFile}
            />
          ) : (
            <FilesPanel {...files} openPath={openPath} onOpenFile={onOpenFile} />
          )}
        </div>
      )}
    </section>
  );
}
