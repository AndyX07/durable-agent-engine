import { ago } from '../format.js';
import { formatSize } from '../run/files.js';
import { FileIcon } from './icons.jsx';

// FilesPanel lists what the run's tools wrote into its folder. The files live
// in the workers' shared workspace; the coordinator reads them for the page.
export default function FilesPanel({ files, error, openPath, onOpenFile }) {
  return (
    <div className="files">
      {error && <p className="effects-error">Files unavailable: {error}</p>}
      {files === null && !error && <p className="muted">Reading the run's folder…</p>}
      {files?.length === 0 && <p className="muted">No files yet. Anything the run writes shows up here.</p>}
      {files?.length > 0 && (
        <ul className="files-list">
          {files.map((file) => (
            <li key={file.path} className={file.path === openPath ? 'file-open' : undefined}>
              <FileIcon />
              <button type="button" className="link file-path" onClick={() => onOpenFile(file.path)}>
                {file.path}
              </button>
              <span className="file-size">{formatSize(file.size)}</span>
              <span className="file-when">{ago(file.modified)}</span>
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
