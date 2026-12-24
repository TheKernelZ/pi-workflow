import { lstatSync, readFileSync } from 'node:fs';
import { isAbsolute, relative, resolve, sep } from 'node:path';

export const stateScope = /^[a-f0-9]{24}$/;
export const resourceName = /^[a-z][a-z0-9-]{0,63}$/;

export function stat(path: string) {
  try { return lstatSync(path); }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
    return undefined;
  }
}

export function inside(root: string, path: string) {
  const rel = relative(root, path);
  if (rel === '..' || rel.startsWith('..' + sep) || isAbsolute(rel)) {
    throw new Error('Path outside workflow directory');
  }
  return rel;
}

/** Check each path component with lstat; callers choose the trusted boundary. */
export function checked(root: string, path: string, kind: 'file' | 'directory', optional = false) {
  const rel = inside(root, path);
  const parts = rel ? rel.split(sep) : [];
  let current = root;
  for (let i = 0; i <= parts.length; i++) {
    const entry = stat(current);
    if (!entry && optional) return false;
    if (entry?.isSymbolicLink()) throw new Error('Symlink denied: ' + (relative(root, current) || current));
    if (!(i === parts.length && kind === 'file' ? entry?.isFile() : entry?.isDirectory())) {
      throw new Error('Missing or invalid workflow ' + kind + ': ' + (relative(root, current) || current));
    }
    if (i < parts.length) current = resolve(current, parts[i]);
  }
  return true;
}

export function readText(root: string, path: string, maxBytes: number) {
  checked(root, path, 'file');
  if (stat(path)!.size > maxBytes) throw new Error('Workflow file too large: ' + relative(root, path));
  const data = readFileSync(path);
  if (data.byteLength > maxBytes) throw new Error('Workflow file too large: ' + relative(root, path));
  return new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(data);
}
