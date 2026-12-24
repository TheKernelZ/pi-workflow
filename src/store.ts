import { mkdirSync, readdirSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { BACKGROUND_CONTEXT as bg } from '@earendil-works/chord/context';
import type { Options, State } from './types.ts';
import { checked, stat } from './paths.ts';
import { open } from './runtime.ts';

const legacyFile = 'workflow.sqlite';
const graphFile = 'graph-v1.sqlite';

const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

export function list(directory: string) {
  const root = resolve(directory);
  if (!checked(dirname(root), root, 'directory', true)) return [];
  return readdirSync(root, { withFileTypes: true })
    .filter(e => e.isDirectory() && uuid.test(e.name) && [legacyFile, graphFile].some(file => stat(join(root, e.name, file))?.isFile()))
    .map(e => e.name).sort();
}

/** A separate, empty SQLite lock file lets the OS release the lease even on SIGKILL. */
export function runFile(directory: string, id: string) {
  if (!uuid.test(id)) throw new Error('Invalid workflow ID');
  const root = resolve(directory);
  const dir = join(root, id);
  if (!checked(dirname(root), dir, 'directory', true)) throw new Error('Unknown workflow ID');
  const files = readdirSync(dir).filter(name => name === legacyFile || /^graph-.*\.sqlite$/.test(name));
  if (files.length !== 1) throw new Error(files.length ? 'Ambiguous workflow format' : 'Unknown workflow ID');
  const [name] = files;
  if (name !== legacyFile && name !== graphFile) throw new Error('Unknown workflow format');
  const file = join(dir, name);
  checked(dir, file, 'file');
  return { file, graph: name === graphFile };
}

export function checkFormat(state: State, store: Pick<Store, 'graph'>) {
  if (store.graph ? state.format !== 'graph-v1' : state.format !== undefined) throw new Error('Workflow format mismatch');
}

export async function acquire(options: Options, id: string, create = false, graphFormat = false) {
  if (!uuid.test(id)) throw new Error('Invalid workflow ID');
  const root = resolve(options.directory);
  const dir = join(root, id);
  let file = join(dir, graphFormat ? graphFile : legacyFile);
  let graph = graphFormat;
  const owner = join(dir, 'owner.lock');
  if (create) {
    checked(dirname(root), root, 'directory', true);
    mkdirSync(root, { mode: 0o700, recursive: true });
    mkdirSync(dir, { mode: 0o700 });
  } else ({ file, graph } = runFile(root, id));
  checked(dir, owner, 'file', true);
  for (const database of [owner, file]) {
    for (const suffix of ['-journal', '-wal', '-shm']) checked(dir, database + suffix, 'file', true);
  }
  const lock = new DatabaseSync(owner, { timeout: 0 });
  try {
    lock.exec('BEGIN IMMEDIATE');
  } catch (error) {
    lock.close();
    throw new Error('Workflow in use: ' + id, { cause: error });
  }
  try {
    const h = await open(file, options.models, options.readOnlyTools, graph ? options.now : undefined, graph);
    return {
      h, graph, dir,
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
