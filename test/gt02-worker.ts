import assert from 'node:assert/strict';
import { executeProbe } from './gt02-workload.ts';

const [directory, mode, observation] = process.argv.slice(2);
assert.ok(mode === 'serial' || mode === 'group' || mode === 'graph');
assert.ok(observation === 'none' || observation === 'normal' || observation === 'slow');
process.send?.({ tag: 'boot' });
const result = await executeProbe(directory, mode, observation);
process.send?.({ tag: 'result', result });
process.disconnect?.();
