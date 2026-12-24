import type { Json, Workflow } from '../src/index.ts';

function measurement(data: Json) {
  if (!data || typeof data !== 'object' || !('lagMs' in data) || !('samples' in data) ||
    typeof data.lagMs !== 'number' || data.lagMs < 0 || typeof data.samples !== 'number' ||
    !Number.isInteger(data.samples) || data.samples < 1) return undefined;
  return { lagMs: data.lagMs, samples: data.samples };
}

export default {
  name: 'diagnosis-evidence', version: 1,
  async run(ctx) {
    const handle = await ctx.spawn('diagnostician', { name: 'diagnostician',
      instructions: '诊断离线队列延迟；猜测不是证据，只根据收到的观测说明结论。' });
    const first = await ctx.send(handle, { id: 'hypothesis', view: { goal: true },
      prompt: '[diagnosis-hypothesis] 当前缺少测量，请用 NEED-MEASUREMENT 指出下一步。',
      verify: text => text === 'NEED-MEASUREMENT' });
    if (first.status !== 'verified') return;
    const input = await ctx.waitFor({ id: 'measure', kind: 'event', message: '提供离线 JSON 测量，例如 {"lagMs":42,"samples":3}' });
    const observed = measurement(input);
    if (!observed) {
      await ctx.conclude({ passed: false, output: { reason: '无有效的离线测量' } });
      return;
    }
    await ctx.set('observation', observed);
    await ctx.artifact('measurement', observed);
    await ctx.evidence('observed-metric', { source: { kind: 'wait', id: 'measure' }, data: observed });
    const supported = observed.samples >= 3 && observed.lagMs > 30;
    const last = await ctx.send(handle, { id: 'interpret', needs: ['hypothesis'],
      prompt: '[diagnosis-interpret] 至少三次且延迟高于 30ms 才支持假设。输出 SUPPORTED 或 NOT-SUPPORTED。测量：' +
        JSON.stringify(await ctx.get('observation')),
      verify: text => text === (supported ? 'SUPPORTED' : 'NOT-SUPPORTED') });
    await ctx.conclude({ passed: supported && last.status === 'verified',
      output: { supported, ...observed }, evidence: ['observed-metric'] });
  }
} satisfies Workflow;
