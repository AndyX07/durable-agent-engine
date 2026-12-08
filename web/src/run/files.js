// The files a run's tools wrote, as the Files tab shows them.

// PREVIEW_LIMIT is the largest file the page shows inline; bigger ones are
// offered as a download, so one huge file can't freeze the page.
export const PREVIEW_LIMIT = 512 * 1024;

export function canPreview(file) {
  return Boolean(file) && file.size <= PREVIEW_LIMIT;
}

const units = ['bytes', 'KB', 'MB', 'GB'];

export function formatSize(bytes) {
  if (bytes < 1024) return bytes === 1 ? '1 byte' : `${bytes} bytes`;
  let size = bytes;
  let unit = 0;
  while (size >= 1024 && unit < units.length - 1) {
    size /= 1024;
    unit += 1;
  }
  return `${size < 10 ? size.toFixed(1) : Math.round(size)} ${units[unit]}`;
}

// fileOf finds a listed file by path, or nothing when the run has no such file.
export function fileOf(files, path) {
  return files?.find((file) => file.path === path) ?? null;
}
