import { appendFileSync, writeSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Coordinator } from '../src/coordination.ts';
import { initializeGraphCoordination, Workflows, type GraphActionNode } from '../src/index.ts';
import { coordinationAt, graphFlow, localAction, pass } from './graph-fixtures.ts';
import { scripted } from './support.ts';

const write: GraphActionNode = { id: 'write', kind: 'action', action: 'private:write', input: 'fixture', verify: pass };

export function unknownFixture(root: string, alias: { current: string }) {
  const coordination = coordinationAt(root);
  coordination.resolve = claim => claim.key === 'alias' ? alias.current : claim.key;
  coordination.verifyCleared = proof => proof.proof === 'verified local restoration';
  const log = (message: string) => appendFileSync(join(root, 'calls.log'), message + '\n');
  const flow = graphFlow([write], {}, { write: localAction(ctx => {
    log('entered');
    alias.current = 'two';
    if (!ctx.authorized()) { log('refused'); throw new Error('Physical alias changed'); }
    log('effect'); return 'OK';
  }, 'alias', { async reconcile() { log('reconcile'); return undefined; } }) });
  const rival = { ...graphFlow([write], {}, { write: localAction(() => { log('rival entered'); return 'OK'; }) }), name: 'unknown-rival' };
  const create = () => new Workflows({ ...scripted(), coordination, directory: join(root, 'runs'), workflows: [flow, rival] });
  return { coordination, flow, rival, create };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { coordination, flow, create } = unknownFixture(process.argv[2], { current: 'one' });
  initializeGraphCoordination(coordination);
  const finish = Coordinator.prototype.finish;
  Coordinator.prototype.finish = function (...args) {
    if (!args[4]) {
      writeSync(1, JSON.stringify({ key: args[0], owner: args[1], claims: args[2], authorization: args[3], pid: process.pid }));
      process.kill(process.pid, 'SIGKILL');
    }
    return finish.apply(this, args);
  };
  await (await create().start(flow.name, 'cut before quarantine')).done;
  throw new Error('Did not reach the quarantine boundary');
}
