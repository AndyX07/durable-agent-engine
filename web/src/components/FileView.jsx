import { useEffect, useState } from 'react';
import { fileUrl, readFileText } from '../api.js';
import { ago } from '../format.js';
import { canPreview, formatSize } from '../run/files.js';
import { FileIcon } from './icons.jsx';

// FileView shows one of the run's files where the task details usually are.
// It reads the file again whenever the listing says it changed, so a file a
// task rewrites stays current.
export default function FileView({ runId, path, file, onClose }) {
  const [content, setContent] = useState({ status: 'loading' });

  useEffect(() => {
    if (!file) {
      setContent({ status: 'missing' });
      return undefined;
    }
    if (!canPreview(file)) {
      setContent({ status: 'large' });
      return undefined;
    }
    const controller = new AbortController();
    setContent({ status: 'loading' });
    readFileText(runId, path, controller.signal)
      .then(({ isText, text }) => setContent(isText ? { status: 'ready', text } : { status: 'binary' }))
      .catch((err) => {
        if (err.name !== 'AbortError') setContent({ status: 'error', message: err.message });
      });
    return () => controller.abort();
    // The file's size and time are what change when a task rewrites it.
  }, [runId, path, file?.size, file?.modified]);

  return (
    <aside className="detail file-view" aria-label={`File ${path}`}>
      <header className="detail-head file-head">
        <div className="file-title">
          <h2>
            <FileIcon /> {path}
          </h2>
          {file && (
            <p className="detail-status">
              {formatSize(file.size)} · written {ago(file.modified)}
            </p>
          )}
        </div>
        <button type="button" className="file-close" onClick={onClose}>
          Back to task
        </button>
      </header>

      {file && (
        <a className="file-download" href={fileUrl(runId, path, { download: true })} download>
          Download
        </a>
      )}

      {content.status === 'loading' && <p className="muted">Reading the file…</p>}
      {content.status === 'ready' && <pre className="file-text">{content.text || '(empty file)'}</pre>}
      {content.status === 'large' && (
        <p className="muted">This file is {formatSize(file.size)}, too big to show here. Download it instead.</p>
      )}
      {content.status === 'binary' && <p className="muted">This isn't a text file. Download it to open it.</p>}
      {content.status === 'missing' && <p className="muted">This file is no longer in the run's folder.</p>}
      {content.status === 'error' && <p className="detail-error">Couldn't read the file: {content.message}</p>}
    </aside>
  );
}
