import type { TestContext } from 'node:test';
import { fork } from 'node:child_process';
import { mkdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { DatabaseSync } from 'node:sqlite';
import { until } from './matrix-support.ts';

export function worker(t: TestContext, directory: string, variant: string, root = '', target = '', cwd = directory) {
  mkdirSync(directory, { recursive: true });
  const child = fork(fileURLToPath(new URL('graph-worker.ts', import.meta.url)), [directory, variant, root, target],
    { cwd, stdio: ['ignore', 'pipe', 'inherit', 'ipc'] });
  const exit = new Promise<{ code: number | null; signal: string | null }>(resolve =>
    child.once('exit', (code, signal) => resolve({ code, signal })));
  const messages: { type: string; key: string }[] = [];
  child.on('message', item => messages.push(item as typeof messages[number]));
  let partial = '';
  child.stdout!.setEncoding('utf8').on('data', (text: string) => {
    partial += text;
    let end: number;
    while ((end = partial.indexOf('\n')) >= 0) {
      const line = partial.slice(0, end);
      partial = partial.slice(end + 1);
      messages.push(JSON.parse(line));
    }
  });
  t.after(async () => { child.kill('SIGKILL'); await exit; });
  const receive = (type: string, key?: string) => until(() => {
    const found = messages.find(message => message.type === type && (key === undefined || key === message.key));
    if (!found && (child.exitCode !== null || child.signalCode !== null)) throw new Error('worker exited before ' + type);
    return found?.key;
  }, value => value !== undefined, `IPC ${type}/${key ?? '(any)'}`).then(value => value!);
  return { child, exit, receive, messages };
}

export function coordinatedRows(root: string, owner?: string) {
  const db = new DatabaseSync(join(root, 'coordination-v1.sqlite'), { readOnly: true, timeout: 50 });
  try {
    const sql = 'SELECT key,owner,status,authorization,ticket FROM operations';
    const rows = owner ? db.prepare(sql + ' WHERE owner=? ORDER BY ticket').all(owner) : db.prepare(sql + ' ORDER BY ticket').all();
    return rows.map(row => ({ key: String(row.key), owner: String(row.owner), status: String(row.status),
      authorization: row.authorization === null ? null : Number(row.authorization), ticket: Number(row.ticket) }));
  } finally { db.close(); }
}

export function externalEvents(root: string) {
  try { return readFileSync(join(root, 'effects.jsonl'), 'utf8').trim().split('\n').filter(Boolean)
    .map(line => JSON.parse(line) as { type: string; key: string }); }
  catch (error) { if ((error as NodeJS.ErrnoException).code === 'ENOENT') return []; throw error; }
}
