import type { Workflow } from '../../src/index.ts';
import { compare } from './measure.ts';

export default {
  name: 'performance-compare', version: 1,
  async run(ctx) {
    const measured = compare(ctx.goal.trim() === 'regression');
    await ctx.artifact('fixture-samples', measured);
    await ctx.evidence('median-comparison', { source: { kind: 'artifact', id: 'fixture-samples' },
      data: { baselineMs: measured.baselineMs, candidateMs: measured.candidateMs, changePercent: measured.changePercent } });
    const report = await ctx.run({ id: 'interpret',
      agent: { name: 'reporter', instructions: '解释固定离线样本；不得修改输入数值或验收阈值。' },
      prompt: '[performance-report] 简述计算结果：' + JSON.stringify(measured), verify: text => text.trim().length > 0 });
    await ctx.conclude({ passed: measured.accepted && report.status === 'verified', output: measured, evidence: ['median-comparison'] });
  }
} satisfies Workflow;
