import { describe, expect, it } from 'vitest';
import { canPreview, fileOf, formatSize, PREVIEW_LIMIT } from './files.js';
import { fileUrl } from '../api.js';

describe('run files', () => {
  it('writes sizes the way people read them', () => {
    expect(formatSize(1)).toBe('1 byte');
    expect(formatSize(900)).toBe('900 bytes');
    expect(formatSize(7234)).toBe('7.1 KB');
    expect(formatSize(18903)).toBe('18 KB');
    expect(formatSize(3 * 1024 * 1024)).toBe('3.0 MB');
  });

  it('shows small files and offers big ones as a download', () => {
    expect(canPreview({ size: 2048 })).toBe(true);
    expect(canPreview({ size: PREVIEW_LIMIT + 1 })).toBe(false);
    expect(canPreview(null)).toBe(false);
  });

  it('finds a file by path, or nothing', () => {
    const files = [{ path: 'report.md', size: 1 }, { path: 'notes/a.md', size: 2 }];
    expect(fileOf(files, 'notes/a.md')).toEqual({ path: 'notes/a.md', size: 2 });
    expect(fileOf(files, 'missing.md')).toBeNull();
    expect(fileOf(null, 'report.md')).toBeNull();
  });

  it('escapes each part of a path but keeps its folders', () => {
    expect(fileUrl('run-1', 'notes/two words.md')).toBe('/runs/run-1/files/notes/two%20words.md');
    expect(fileUrl('run-1', 'report.md', { download: true })).toBe('/runs/run-1/files/report.md?download=1');
  });
});
