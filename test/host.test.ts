import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { cpSync, existsSync, mkdirSync, readFileSync, symlinkSync, writeFileSync } from 'node:fs';
import { createInterface } from 'node:readline';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { scripted, temp } from './support.ts';
import { Workflows } from '../src/index.ts';
import { matrix } from './matrix-support.ts';

const root = fileURLToPath(new URL('../', import.meta.url));

function launch(home: string, hold = false, extension = root, checkCommands?: (names: string[]) => void, probe?: string) {
  const child = spawn('pi', [
    '--offline', '--mode', 'rpc', '--no-session', '-ne', '-ns', '-np', '-nc', '-na', '--no-mcp',
    '-e', join(root, 'test/provider.ts'), '-e', extension, '--model', 'faux/faux-1'
  ], {
    cwd: home, env: {
      HOME: home, PATH: process.env.PATH, PI_CODING_AGENT_DIR: join(home, 'agent'), TMPDIR: home, PI_OFFLINE: '1',
      TEST_HOLD: hold ? 'yes' : 'no', TEST_GRAPH_TRACE: join(home, 'model.trace'), TEST_OBSERVATION_PROBE: probe
    }
  });
  const lines = createInterface({ input: child.stdout });
  const events = lines[Symbol.asyncIterator]();
  const transcript: string[] = [];
  lines.on('line', line => transcript.push(line));
  let stderr = '';
  child.stderr.on('data', text => { stderr += text; });
  const closed = new Promise(resolve => child.once('close', resolve));
  const send = (data: object) => child.stdin.write(JSON.stringify(data) + '\n');
  async function waitFor(pattern: RegExp, allowError = false) {
    for (;;) {
      const { done, value } = await events.next();
      if (done) throw new Error('Pi stopped: ' + stderr);
      const item = JSON.parse(value);
      if (item.success === false || (item.notifyType === 'error' && !allowError) || item.type === 'extension_error') {
        throw new Error(value + ' ' + stderr);
      }
      if (item.command === 'get_commands') {
        const names = item.data.commands.map((c: { name: string }) => c.name);
        assert.ok(names.includes('workflow'), 'Missing /workflow: ' + stderr + ' ' + JSON.stringify(names));
        assert.ok(!names.includes('subagent'));
        checkCommands?.(names);
        return 'ready';
      }
      if (item.method === 'notify' && pattern.test(item.message)) return String(item.message);
    }
  }
  send({ type: 'get_commands' });
  return {
    waitFor,
    captured: () => ({ stdout: transcript.join('\n'), stderr }),
    prompt(message: string) { send({ type: 'prompt', message: '/workflow ' + message }); },
    alias(name: string, goal: string) { send({ type: 'prompt', message: '/' + name + ' ' + goal }); },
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

function fixture(root: string, path: string, source: string) {
  const file = join(root, path);
  mkdirSync(dirname(file), { recursive: true });
  writeFileSync(file, source);
}

const definition = (name: string, prefix = '') => `${prefix}
export default { name: '${name}', version: 1, async run(ctx: any) {
  await ctx.run({ id: '${name}-answer', agent: { name: 'author', instructions: 'Answer the task' },
    prompt: ctx.goal, verify: (text: string) => text === 'OFFLINE-OK' });
}};
`;

test('Pi RPC discovers both trusted TS layouts, separates definitions and runs, and reopens by run ID', { timeout: 16000 }, async t => {
  const home = temp(t);
  const definitions = join(home, 'agent/workflows');
  fixture(definitions, 'probe.ts', definition('probe'));
  fixture(definitions, 'folder/helper.ts', 'export const version: number = 1;');
  fixture(definitions, 'folder/workflow.ts', definition('folder', "import { version } from './helper.ts';")
    .replace('version: 1', 'version'));
  function check(names: string[]) {
    for (const name of ['workflow', 'probe', 'folder']) assert.equal(names.filter(n => n === name).length, 1, names.join(','));
  }
  const first = launch(home, true, root, check);
  t.after(() => first.kill());
  await first.waitFor(/ready/);
  first.prompt('definitions');
  assert.match(await first.waitFor(/probe/), /folder/);
  first.prompt('list');
  await first.waitFor(/No workflow runs/);
  first.alias('probe', 'park-me');
  const id = (await first.waitFor(/running/)).match(/[0-9a-f-]{36}/)![0];
  first.prompt('pause ' + id);
  await first.waitFor(/paused/);
  first.prompt('start folder compare');
  const other = (await first.waitFor(/completed/)).match(/[0-9a-f-]{36}/)![0];
  await first.close();

  const second = launch(home, false, root, check);
  t.after(() => second.kill());
  await second.waitFor(/ready/);
  second.prompt('resume ' + id);
  await second.waitFor(/probe .* completed/);
  for (const run of [id, other]) {
    second.prompt('result ' + run);
    await second.waitFor(/answer: OFFLINE-OK/);
  }
  second.prompt('start probe flat via workflow');
  await second.waitFor(/probe .* completed/);
  second.alias('folder', 'folder via alias');
  await second.waitFor(/folder .* completed/);
  await second.close();
});

test('bad or ambiguous discovery candidates are isolated without executing linked, project or state entries', { timeout: 12000 }, async t => {
  const home = temp(t);
  const definitions = join(home, 'agent/workflows');
  fixture(definitions, 'good.ts', definition('good'));
  fixture(definitions, 'duplicate.ts', 'throw new Error("duplicate-entry-ran");');
  fixture(definitions, 'duplicate/workflow.ts', 'throw new Error("duplicate-directory-ran");');
  fixture(definitions, 'bad.ts', 'export default { name: "bad", version: 0 };');
  fixture(definitions, 'throws.ts', 'throw new Error("bad-definition-sentinel");');
  fixture(definitions, 'ask.ts', 'throw new Error("builtin-override-ran");');
  fixture(definitions, 'a12345678901234567890123/workflow.ts', definition('a12345678901234567890123'));
  fixture(home, '.pi/workflows/project.ts', definition('project'));
  fixture(home, 'outside.ts', 'throw new Error("symlink-target-ran");');
  symlinkSync(join(home, 'outside.ts'), join(definitions, 'linked.ts'));
  mkdirSync(join(definitions, 'linkhelp'));
  symlinkSync(join(home, 'outside.ts'), join(definitions, 'linkhelp/helper.ts'));
  fixture(definitions, 'linkhelp/workflow.ts', definition('linkhelp', "import './helper.ts';"));
  const pi = launch(home, false, root, names => {
    assert.ok(names.includes('good'), names.join(','));
    for (const name of ['duplicate', 'bad', 'throws', 'linked', 'linkhelp', 'project', 'a12345678901234567890123']) {
      assert.ok(!names.includes(name), name);
    }
  });
  t.after(() => pi.kill());
  await pi.waitFor(/ready/);
  pi.prompt('definitions');
  const report = await pi.waitFor(/good/);
  assert.match(report, /duplicate.*(?:duplicate|ambiguous)/i);
  assert.match(report, /bad-definition-sentinel/);
  assert.match(report, /linked.*symlink/i);
  assert.match(report, /linkhelp.*symlink/i);
  assert.doesNotMatch(report, /symlink-target-ran|builtin-override-ran|duplicate-entry-ran|duplicate-directory-ran/);
  pi.prompt('start linked foo');
  await pi.waitFor(/Unknown workflow: linked/, true);
  pi.alias('good', 'unaffected');
  await pi.waitFor(/completed/);
  await pi.close();
});

function runId(message: string) {
  const id = message.match(/[0-9a-f-]{36}/)?.[0];
  assert.ok(id, message);
  return id;
}

function waitKey(message: string) {
  const key = message.match(/key=([a-f0-9]{64})/)?.[1];
  assert.ok(key, message);
  return key;
}

test('definition dependencies are pinned before resume, even if the workflow version stays the same', { timeout: 12000 }, async t => {
  const home = temp(t);
  const definitions = join(home, 'agent/workflows');
  fixture(definitions, 'pinned/helper.ts', 'export const version = 1;');
  fixture(definitions, 'pinned/workflow.ts', definition('pinned', "import { version } from './helper.ts';")
    .replace('version: 1', 'version'));
  const first = launch(home, true);
  t.after(() => first.kill());
  await first.waitFor(/ready/);
  first.alias('pinned', 'park-me');
  const id = runId(await first.waitFor(/running/));
  first.prompt('pause ' + id);
  await first.waitFor(/paused/);
  await first.close();

  fixture(definitions, 'pinned/helper.ts', 'export const version = 1; // changed bytes');
  const second = launch(home);
  t.after(() => second.kill());
  await second.waitFor(/ready/);
  second.prompt('resume ' + id);
  await second.waitFor(/fingerprint mismatch/, true);
  second.prompt('status ' + id);
  assert.match(await second.waitFor(/paused/), /pinned/);
  await second.close();
});

test('a symlinked user definition root is neither scanned nor used for state', { timeout: 12000 }, async t => {
  const home = temp(t);
  fixture(home, 'outside/probe.ts', definition('probe'));
  mkdirSync(join(home, 'agent'));
  symlinkSync(join(home, 'outside'), join(home, 'agent/workflows'));
  const pi = launch(home, false, root, names => assert.ok(!names.includes('probe')));
  t.after(() => pi.kill());
  await pi.waitFor(/ready/);
  pi.prompt('definitions');
  await pi.waitFor(/Discovery: .*Symlink denied/);
  pi.prompt('start ask nothing should run');
  await pi.waitFor(/Symlink denied/, true);
  await pi.close();
});

test('three independent examples run through Pi RPC: rework with approval, diagnosis with new evidence, and measured comparison',
  { timeout: 20000 }, async t => {
    const home = temp(t);
    const definitions = join(home, 'agent/workflows');
    mkdirSync(definitions, { recursive: true });
    const examples = ['delivery-rework', 'diagnosis-evidence.ts', 'performance-compare'];
    for (const name of examples) cpSync(join(root, 'examples', name), join(definitions, name), { recursive: true });
    const first = launch(home, false, root, names => {
      for (const name of examples) assert.equal(names.filter(item => item === name.replace(/\.ts$/, '')).length, 1);
    });
    t.after(() => first.kill());
    await first.waitFor(/ready/);
    first.alias('delivery-rework', 'offline rehearsal');
    const delivery = runId(await first.waitFor(/running/));
    const parked = await first.waitFor(/wait approval/);
    const approval = waitKey(parked);
    assert.match(parked, /draft: verified[\s\S]*review: verified[\s\S]*rework: verified/);
    assert.match(parked, /turns: 3/);
    assert.match(parked, /approval input sha256=.*"checks":2.*reworked fixture/);
    await first.close();

    const pi = launch(home);
    t.after(() => pi.kill());
    await pi.waitFor(/ready/);
    pi.prompt('approve ' + delivery + ' ' + '0'.repeat(64));
    await pi.waitFor(/Unknown wait key/, true);
    pi.prompt('resume ' + delivery);
    const stillWaiting = await pi.waitFor(/wait approval/);
    assert.equal(waitKey(stillWaiting), approval);
    assert.match(stillWaiting, /turns: 3\naction record-candidate .*: approval/);
    pi.prompt('approve ' + delivery + ' ' + approval);
    assert.match(await pi.waitFor(/Response recorded/), /waiting[\s\S]*action record-candidate .*: approval/);
    pi.prompt('status ' + delivery);
    assert.match(await pi.waitFor(/wait approval/), /waiting[\s\S]*action record-candidate .*: approval/);
    pi.prompt('resume ' + delivery);
    assert.match(await pi.waitFor(/delivery-rework .* completed/), /turns: 3\naction record-candidate .*: completed/);
    pi.prompt('result ' + delivery);
    const result = await pi.waitFor(/business passed:/);
    assert.match(result, /"reworked": true/);
    assert.match(result, /"fixtureReceipt": "[0-9a-f]{64}"/);
    pi.prompt('artifact ' + delivery + ' candidate');
    assert.match(await pi.waitFor(/candidate: \{/), /"checks": 2/);

    pi.prompt('start delivery-rework reject this fixture');
    const rejected = runId(await pi.waitFor(/running/));
    const anotherApproval = waitKey(await pi.waitFor(/wait approval/));
    pi.prompt('reject ' + rejected + ' ' + anotherApproval + ' local reviewer rejected');
    await pi.waitFor(/Response recorded/);
    pi.prompt('resume ' + rejected);
    assert.match(await pi.waitFor(/delivery-rework .* blocked/), /action record-candidate .*: rejected.*local reviewer rejected/);

    pi.alias('diagnosis-evidence', 'offline queue delay');
    const diagnosis = runId(await pi.waitFor(/running/));
    const event = waitKey(await pi.waitFor(/wait event measure/));
    pi.prompt('resume ' + diagnosis);
    await pi.waitFor(/wait event measure/);
    pi.prompt('respond ' + diagnosis + ' ' + event + ' {"lagMs": 42, "samples": 3}');
    assert.match(await pi.waitFor(/Response recorded/), /waiting/);
    pi.prompt('resume ' + diagnosis);
    assert.match(await pi.waitFor(/diagnosis-evidence .* completed/), /interpret: verified/);
    pi.prompt('result ' + diagnosis);
    assert.match(await pi.waitFor(/business passed:/), /"supported": true[\s\S]*evidence observed-metric:.*"kind":"wait"/);

    for (const [goal, end, value] of [['improvement', 'completed', '-19.61'], ['regression', 'blocked', '22.55']]) {
      pi.alias('performance-compare', goal);
      const comparison = runId(await pi.waitFor(/running/));
      assert.match(await pi.waitFor(new RegExp('performance-compare .* ' + end)), /interpret: verified/);
      pi.prompt('result ' + comparison);
      const report = await pi.waitFor(/business (passed|failed):/);
      assert.match(report, new RegExp('"changePercent": ' + value.replace('.', '\\.')));
    }
    await pi.close();
  });

for (const variant of ['rpc-start-status-watch-events-unwatch', 'pause-reopen', 'respond', 'cancel', 'second-process-observer'] as const)
  matrix('OB07', variant, async t => {
    const home = temp(t);
    fixture(home, 'agent/workflows/graph-probe.ts', `export default {
      name: 'graph-probe', version: 1, graphFormat: 1, async run(ctx: any) {
        const graph = await ctx.graph({ id: 'probe', generation: 1, version: 1, nodes: [
          { id: 'model', kind: 'agent', agent: { name: 'answer', instructions: 'Use fixture.' }, prompt: 'park-me', verify: (v: unknown) => v === 'OFFLINE-OK' },
          { id: 'gate', kind: 'wait', wait: 'input', message: 'TEST-MARKER', verify: (v: unknown) => v === 'yes' }
        ] });
        await ctx.conclude({ passed: graph.passed, output: null });
      }
    }`);
    type Observation = NonNullable<Awaited<ReturnType<Workflows['observeGraph']>>>;
    type Summary = Observation['snapshot'] & Pick<Observation, 'realtime' | 'gap'>;
    const count = () => readFileSync(join(home, 'model.trace'), 'utf8').trim().split('\n').length;
    const hold = variant !== 'respond' && variant !== 'cancel';
    const owner = launch(home, hold);
    t.after(owner.kill);
    await owner.waitFor(/ready/);
    owner.prompt('start graph-probe TEST-MARKER');
    const id = (await owner.waitFor(/^workflow .+ running$/)).match(/[0-9a-f-]{36}/)![0];
    if (!hold) await owner.waitFor(new RegExp(`workflow ${id} waiting`));
    owner.prompt('watch ' + id);
    let message = await owner.waitFor(/^\{"realtime":/);
    let current = JSON.parse(message) as Summary;
    if (hold) while (!current.graphs[0]?.nodes.some(node => node.id === 'model' && node.status === 'running')) {
      message = await owner.waitFor(/^\{"realtime":/);
      current = JSON.parse(message) as Summary;
    }
    assert.doesNotMatch(message, /TEST-MARKER/);
    assert.equal(current.id, id);
    const trace: (string | number | boolean)[][] = [[current.status, current.seq, current.realtime]];
    if (variant === 'rpc-start-status-watch-events-unwatch') {
      owner.prompt('status ' + id);
      const status = JSON.parse(await owner.waitFor(/^\{"realtime":/)) as Summary;
      assert.equal(status.realtime, true);
      assert.equal(status.graphs[0].nodes.find(n => n.id === 'model')?.status, 'running');
      owner.prompt('events ' + id + ' 0');
      const seen = JSON.parse(await owner.waitFor(/^\{"realtime":.*"events":/)) as Observation;
      assert.equal(seen.gap, false);
      assert.equal(seen.events[0].type, 'graph_open');
      assert.ok(seen.events.every((event, i) => event.seq === i + 1));
      trace.push(seen.events.map(e => e.type));
      owner.prompt('unwatch ' + id);
      await owner.waitFor(/Graph watch stopped/);
    } else if (variant === 'second-process-observer') {
      const observer = launch(home);
      t.after(observer.kill); await observer.waitFor(/ready/);
      observer.prompt('status ' + id);
      const passive = JSON.parse(await observer.waitFor(/^\{"realtime":/)) as Summary;
      assert.equal(passive.realtime, false); assert.equal(passive.id, id);
      observer.prompt('resume ' + id);
      await observer.waitFor(/Workflow in use/, true);
      await observer.close();
      trace.push([passive.status, passive.seq, passive.realtime]);
    } else if (variant === 'pause-reopen') {
      owner.prompt('pause ' + id); await owner.waitFor(new RegExp(id + ' paused'));
      await owner.close();
      const restarted = launch(home);
      t.after(restarted.kill); await restarted.waitFor(/ready/);
      restarted.prompt('status ' + id);
      const passive = JSON.parse(await restarted.waitFor(/^\{"realtime":/)) as Summary;
      assert.equal(passive.status, 'paused'); assert.equal(passive.realtime, false);
      restarted.prompt('resume ' + id); await restarted.waitFor(new RegExp(id + ' waiting'));
      await restarted.close();
      assert.equal(count(), 2);
      return { expected: 2, actual: count(), trace: [...trace, [passive.status, passive.seq, passive.realtime], ['waiting']] };
    } else {
      const graph = current.graphs[0], gate = graph.nodes.find(n => n.id === 'gate')!;
      assert.equal(current.status, 'waiting'); assert.equal(current.realtime, false);
      if (variant === 'respond') {
        owner.prompt('respond ' + id + ' ' + gate.wait!.key + ' "yes"');
        await owner.waitFor(/Response recorded; explicit resume required/);
        owner.prompt('status ' + id);
        const passive = JSON.parse(await owner.waitFor(/^\{"realtime":/)) as Summary;
        assert.equal(passive.status, 'waiting');
        assert.equal(passive.graphs[0].nodes.find(n => n.id === 'gate')?.next, 'resume');
        assert.equal(count(), 1);
        owner.prompt('resume ' + id); await owner.waitFor(new RegExp(id + ' completed'));
      } else {
        owner.prompt(`cancel-node ${id} ${graph.position} ${graph.generation} ${gate.key} ${gate.revision}`);
        await owner.waitFor(/Graph cancellation recorded/);
        owner.prompt('resume ' + id); await owner.waitFor(new RegExp(id + ' blocked'));
      }
      owner.prompt('events ' + id + ' 0');
      const seen = JSON.parse(await owner.waitFor(/^\{"realtime":.*"events":/)) as Observation;
      const gateEvents = seen.events.filter(e => e.node === 'gate').map(e => e.type);
      assert.deepEqual(gateEvents, variant === 'respond' ? ['ready', 'awaiting_response', 'response_recorded', 'response_activated', 'verified'] :
        ['ready', 'awaiting_response', 'cancelled']);
      trace.push(gateEvents);
    }
    await owner.close();
    assert.equal(count(), 1);
    return { expected: 1, actual: count(), trace };
  });

for (const part of ['prompt', 'tool-input', 'output', 'error', 'path', 'approval'] as const)
  for (const format of ['marker', 'escape', 'oversize'] as const) matrix('OB06', part + '.' + format, async t => {
    const home = temp(t), directory = join(home, 'runs'), trace = join(home, 'private-trace.txt'), file = join(home, 'probe.json');
    const marker = 'OB_PRIVATE_' + (format === 'escape' ? '\u001b[31m\u0007pink\u001b[0m' : format === 'oversize' ? 'Z'.repeat(1600) : 'BODY');
    const forbiddenPath = format === 'oversize' ? Array(12).fill('Z'.repeat(120)).concat('OB_PRIVATE_LEAF').join('/') : marker;
    writeFileSync(file, JSON.stringify({ part, marker, trace, directory, forbiddenPath }));
    const host = launch(home, false, join(root, 'test/graph-rpc-probe.ts'), undefined, file);
    t.after(host.kill);
    await host.waitFor(/ready/);
    host.prompt('start observation-probe safe-goal');
    const id = (await host.waitFor(/^workflow .+ running$/)).match(/[0-9a-f-]{36}/)![0];
    const failure = part === 'error' || part === 'path';
    let pendingStatus = '';
    if (part === 'approval') {
      await host.waitFor(new RegExp(id + ' waiting'));
      host.prompt('status ' + id);
      pendingStatus = await host.waitFor(/^\{"realtime":/);
      const saved = JSON.parse(pendingStatus);
      const approval = saved.graphs[0].nodes[0].wait;
      assert.equal(approval.kind, 'approval');
      assert.equal(existsSync(trace), false, 'Action must not execute while awaiting approval');
      host.prompt(`approve ${id} ${approval.key}`);
      await host.waitFor(/Response recorded/);
      host.prompt('resume ' + id);
    }
    if (failure) await host.waitFor(/Graph execution interrupted/, true);
    else await host.waitFor(new RegExp(id + ' completed'));
    host.prompt('status ' + id);
    const status = await host.waitFor(/^\{"realtime":/);
    host.prompt('watch ' + id);
    const watch = await host.waitFor(/^\{"realtime":/);
    host.prompt('events ' + id + ' 0');
    const events = await host.waitFor(/^\{"realtime":.*"events":/);
    await host.close();
    const ingestion = readFileSync(trace, 'utf8').trim();
    const ingested = { prompt: 'prompt seen', 'tool-input': 'tool payload seen', output: 'output seen', error: 'error raised', path: 'path opened', approval: 'approval seen' }[part];
    assert.equal(ingestion, ingested);
    const stream = host.captured();
    const projection = readFileSync(join(directory, id, 'graph-status.json'), 'utf8');
    const exportPath = join(home, 'public-export.json');
    writeFileSync(exportPath, JSON.stringify({ status: JSON.parse(status), watch: JSON.parse(watch), events: JSON.parse(events), projection: JSON.parse(projection) }));
    const titles = ['status', 'watch', 'events', 'stdout', 'stderr', 'sidecar', 'public-export'];
    const surfaces = [status, watch, events, stream.stdout, stream.stderr, projection, readFileSync(exportPath, 'utf8')];
    if (pendingStatus) { titles.push('awaiting-action-approval'); surfaces.push(pendingStatus); }
    const leaks = surfaces.filter(surface => /OB_PRIVATE_|Z{100}|\x1b|\x07|\\u00(?:1b|07)/i.test(surface)).length;
    const expected = { surfaces: part === 'approval' ? 8 : 7, leaks: 0, ingestion: ingested, final: failure ? 'interrupted' : 'completed' };
    const actual = { surfaces: surfaces.length, leaks, ingestion, final: String(JSON.parse(status).status) };
    assert.deepEqual(actual, expected);
    assert.equal(JSON.parse(events).events[0].type, 'graph_open');
    return { expected, actual, trace: { run: id, part, format, publicSeq: JSON.parse(events).snapshot.seq,
      titles, bytes: surfaces.map(text => Buffer.byteLength(text)) } };
  });

matrix('OB07', 'session-cleanup', async t => {
  const home = temp(t), directory = join(home, 'runs'), trace = join(home, 'timers.txt'), file = join(home, 'probe.json');
  writeFileSync(file, JSON.stringify({ part: 'cleanup', marker: '', trace, directory, forbiddenPath: '' }));
  const host = launch(home, true, join(root, 'test/graph-rpc-probe.ts'), undefined, file);
  t.after(host.kill);
  await host.waitFor(/ready/);
  host.prompt('start observation-probe safe-goal');
  const id = (await host.waitFor(/^workflow .+ running$/)).match(/[0-9a-f-]{36}/)![0];
  host.prompt('watch ' + id);
  let view = JSON.parse(await host.waitFor(/^\{"realtime":/));
  while (view.graphs[0]?.nodes[0]?.status !== 'running') view = JSON.parse(await host.waitFor(/^\{"realtime":/));
  assert.equal(view.realtime, true);
  await host.close();
  const clean = readFileSync(trace, 'utf8').trim().split('\n');
  assert.deepEqual(clean.filter(line => line.startsWith('allocated')).sort(), ['allocated flush', 'allocated pollGraphWatch']);
  assert.deepEqual(clean.filter(line => line.startsWith('cleared')).sort(), ['cleared flush', 'cleared pollGraphWatch']);
  const passive = (await new Workflows({ ...scripted(), directory, workflows: [] }).observeGraph(id))!;
  const expected = { timers: 'leaked 0', status: 'paused', realtime: false };
  const actual = { timers: clean.at(-1)!, status: passive.snapshot.status, realtime: passive.realtime };
  assert.deepEqual(actual, expected);
  return { expected, actual, trace: { timers: clean, realtimeSeq: Number(view.seq), closedSeq: passive.snapshot.seq } };
});


test('N10 isolated Pi RPC exposes only the outer wait reply handle and resume state', { timeout: 20000 }, async t => {
  const home = temp(t), fixtureFile = join(home, 'round2-probe.json');
  writeFileSync(fixtureFile, '{}');
  const pi = launch(home, false, join(root, 'test/round2-rpc-probe.ts'), undefined, fixtureFile);
  t.after(pi.kill);
  await pi.waitFor(/ready/);
  pi.prompt('start outer-wait offline');
  const id = (await pi.waitFor(/^workflow .+ running$/)).match(/[0-9a-f-]{36}/)![0];
  await pi.waitFor(new RegExp(id + ' waiting'));
  const surfaces: string[] = [];
  async function read(command: string) {
    pi.prompt(command + ' ' + id);
    const message = await pi.waitFor(/^\{"realtime":/);
    surfaces.push(message);
    return JSON.parse(message);
  }
  const status = await read('status'), key: string = status.outerWait?.key;
  assert.match(key, /^[a-f0-9]{64}$/);
  assert.deepEqual(status.outerWait, { kind: 'input', key, answered: false, next: 'respond' });
  assert.deepEqual((await read('events')).snapshot.outerWait, status.outerWait);
  assert.deepEqual((await read('watch')).outerWait, status.outerWait);
  pi.prompt(`respond ${id} ${key} "ROUND2_PRIVATE_ANSWER"`);
  await pi.waitFor(/Response recorded; explicit resume required/);
  const waiting = await read('status');
  assert.equal(waiting.status, 'waiting');
  assert.equal(waiting.seq, status.seq, 'outer response need not advance the graph cursor');
  assert.deepEqual(waiting.outerWait, { ...status.outerWait, answered: true, next: 'resume' });
  pi.prompt('resume ' + id);
  await pi.waitFor(/resume requested/);
  await pi.waitFor(new RegExp(id + ' completed'));
  const complete = await read('status');
  assert.equal(complete.status, 'completed');
  assert.equal(complete.outerWait, undefined);
  assert.equal((await read('events')).snapshot.outerWait, undefined);
  surfaces.push(readFileSync(join(home, 'runs', id, 'graph-status.json'), 'utf8'));
  await pi.close();
  assert.doesNotMatch(surfaces.join('\n'), /ROUND2_PRIVATE_|\x1b|\x07|\\u00(?:1b|07)/i);
  const notices = pi.captured().stdout.split('\n').flatMap(line => {
    const msg = JSON.parse(line); return msg.method === 'notify' ? [String(msg.message)] : [];
  });
  assert.doesNotMatch(notices.join('\n'), /ROUND2_PRIVATE_/);
  assert.equal(notices.filter(message => message.startsWith(`workflow ${id} completed`)).length, 1);
});

test('N11 isolated Pi RPC notices one completion for multiple resumes of the same active run', { timeout: 20000 }, async t => {
  const home = temp(t), fixtureFile = join(home, 'round2-probe.json');
  writeFileSync(fixtureFile, '{}');
  const pi = launch(home, false, join(root, 'test/round2-rpc-probe.ts'), undefined, fixtureFile);
  t.after(pi.kill);
  await pi.waitFor(/ready/);
  pi.prompt('start matrix-graph offline');
  const id = (await pi.waitFor(/^workflow .+ running$/)).match(/[0-9a-f-]{36}/)![0];
  pi.alias('probe-ready', ''); await pi.waitFor(/entered barrier/);
  pi.prompt('status ' + id);
  const current = JSON.parse(await pi.waitFor(/^\{"realtime":/));
  const keys = (current.graphs[0].nodes as Array<{ wait?: { key: string } }>).flatMap(node => node.wait ? [node.wait.key] : []);
  assert.equal(keys.length, 2);
  for (const key of keys) {
    pi.prompt(`respond ${id} ${key} "OK"`); await pi.waitFor(/Response recorded/);
    pi.prompt('resume ' + id); await pi.waitFor(/resume requested/);
  }
  pi.alias('probe-release', ''); await pi.waitFor(/released barrier/); await pi.waitFor(new RegExp(id + ' completed'));
  pi.prompt('events ' + id);
  const events = JSON.parse(await pi.waitFor(/^\{"realtime":/));
  assert.equal(events.snapshot.status, 'completed');
  assert.equal(events.events.filter((event: { type: string }) => event.type === 'response_activated').length, 2);
  await pi.close();
  const notices = pi.captured().stdout.split('\n').flatMap(line => {
    const msg = JSON.parse(line); return msg.method === 'notify' ? [String(msg.message)] : [];
  });
  assert.equal(notices.filter(message => message === `workflow ${id} resume requested`).length, 2);
  assert.equal(notices.filter(message => message.startsWith(`workflow ${id} completed`)).length, 1);
  assert.equal(readFileSync(join(home, 'calls.log'), 'utf8'), 'entered\n');
});
