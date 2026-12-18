import { existsSync, lstatSync, mkdirSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { BACKGROUND_CONTEXT as bg } from '@earendil-works/chord/context';
import type { Options } from './types.ts';
import { open } from './runtime.ts';

const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

export function list(directory: string) {
  if (!existsSync(directory)) return [];
  return readdirSync(directory, { withFileTypes: true })
    .filter(e => e.isDirectory() && uuid.test(e.name) && existsSync(join(directory, e.name, 'workflow.sqlite')))
    .map(e => e.name);
}

/** A separate, empty SQLite lock file lets the OS release the lease even on SIGKILL. */
export async function acquire(options: Options, id: string, create = false) {
  if (!uuid.test(id)) throw new Error('Invalid workflow ID');
  const dir = join(options.directory, id);
  const file = join(dir, 'workflow.sqlite');
  if (create) {
    mkdirSync(options.directory, { mode: 0o700, recursive: true });
    mkdirSync(dir, { mode: 0o700 });
  } else if (!existsSync(file) || !lstatSync(dir).isDirectory() || !lstatSync(file).isFile()) {
    throw new Error('Unknown workflow ID');
  }
  const lock = new DatabaseSync(join(dir, 'owner.lock'), { timeout: 0 });
  try {
    lock.exec('BEGIN IMMEDIATE');
  } catch (error) {
    lock.close();
    throw new Error('Workflow in use: ' + id, { cause: error });
  }
  try {
    const h = await open(file, options.models, options.readOnlyTools);
    return {
      h,
      async release() {
        try { await h.close(bg); } finally { lock.close(); }
      }
    };
  } catch (error) {
    lock.close();
    throw error;
  }
}

export type Store = Awaited<ReturnType<typeof acquire>>;
