import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { temp } from './support.ts';

const root = fileURLToPath(new URL('../', import.meta.url));

function launch(home: string, hold = false, extension = root) {
  const child = spawn('pi', [
    '--offline', '--mode', 'rpc', '--no-session', '-ne', '-ns', '-np', '-nc', '-na', '--no-mcp',
    '-e', join(root, 'test/provider.ts'), '-e', extension, '--model', 'faux/faux-1'
  ], {
    cwd: home, env: {
      HOME: home, PATH: process.env.PATH, PI_CODING_AGENT_DIR: join(home, 'agent'),
      TEST_HOLD: hold ? 'yes' : 'no'
    }
  });
  const events = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
  let stderr = '';
  child.stderr.on('data', text => { stderr += text; });
  const closed = new Promise(resolve => child.once('close', resolve));
  const send = (data: object) => child.stdin.write(JSON.stringify(data) + '\n');
  async function waitFor(pattern: RegExp) {
    for (;;) {
      const { done, value } = await events.next();
      if (done) throw new Error('Pi stopped: ' + stderr);
      const item = JSON.parse(value);
      if (item.success === false || item.notifyType === 'error' || item.type === 'extension_error') {
        throw new Error(value + ' ' + stderr);
      }
      if (item.command === 'get_commands') {
        const names = item.data.commands.map((c: { name: string }) => c.name);
        assert.ok(names.includes('workflow'), 'Missing /workflow: ' + stderr + ' ' + JSON.stringify(names));
        assert.ok(!names.includes('subagent'));
        return 'ready';
      }
      if (item.method === 'notify' && pattern.test(item.message)) return String(item.message);
    }
  }
  send({ type: 'get_commands' });
  return {
    waitFor,
    prompt(message: string) { send({ type: 'prompt', message: '/workflow ' + message }); },
    async close() {
      child.stdin.end();
      await closed;
    },
    kill() { child.kill('SIGKILL'); }
  };
}

test('Pi RPC loads the local package alone, starts, parks, reopens and reads the verified result', { timeout: 25000 }, async t => {
  const home = temp(t);
  const first = launch(home, true);
  t.after(() => first.kill());
  await first.waitFor(/ready/);
  first.prompt('start ask park-me');
  const started = await first.waitFor(/running/);
  const id = started.match(/[0-9a-f-]{36}/)?.[0];
  assert.ok(id, started);
  first.prompt('status ' + id);
  await first.waitFor(/running/);
  first.prompt('pause ' + id);
  await first.waitFor(/paused/);
  first.prompt('start ask park-me');
  const other = (await first.waitFor(/running/)).match(/[0-9a-f-]{36}/)?.[0];
  assert.ok(other && other !== id);
  await first.close();

  const second = launch(home);
  t.after(() => second.kill());
  await second.waitFor(/ready/);
  second.prompt('list');
  await second.waitFor(new RegExp(id));
  second.prompt('status ' + other);
  await second.waitFor(new RegExp(other + ' paused'));
  second.prompt('resume ' + id);
  await second.waitFor(/completed/);
  second.prompt('result ' + id);
  await second.waitFor(/OFFLINE-OK/);
  second.prompt('start brief compare');
  await second.waitFor(/completed/);
  await second.close();
});

test('a trusted TypeScript file can supply its own workflow without changing the package', { timeout: 12000 }, async t => {
  const session = launch(temp(t), false, join(root, 'examples/synthesis.ts'));
  t.after(() => session.kill());
  await session.waitFor(/ready/);
  session.prompt('start synthesis 2026 年开了两次会议');
  const result = await session.waitFor(/completed|blocked/);
  assert.match(result, /edit: verified/);
  session.prompt('result ' + result.match(/[0-9a-f-]{36}/)?.[0]);
  await session.waitFor(/摘要：OFFLINE-OK/);
  await session.close();
});
