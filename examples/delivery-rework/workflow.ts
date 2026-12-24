import type { Agent, Workflow } from '../../src/index.ts';

const reviewer: Agent = { name: 'reviewer', instructions: '只在已提供的草稿检查数量足够时允许接受；不授予权限。' };

function candidate(text: string) {
  const value: unknown = JSON.parse(text);
  if (!value || typeof value !== 'object' || !('checks' in value) || !('summary' in value) ||
    typeof value.checks !== 'number' || !Number.isInteger(value.checks) || value.checks < 0 || value.checks > 20 ||
    typeof value.summary !== 'string' || !value.summary.trim() || value.summary.length > 500) {
    throw new Error('Invalid candidate fixture');
  }
  return { checks: value.checks, summary: value.summary };
}

export default {
  name: 'delivery-rework', version: 1,
  uses: { roles: ['private:builder'], skills: ['private:checklist'], actions: ['private:record'] },
  resources: {
    roles: { builder: { markdown: true, thinkingLevel: 'off', skills: ['private:checklist'] } },
    actions: { record: {
      version: 1, requiresApproval: true,
      validate(input) {
        return Boolean(input && typeof input === 'object' && 'checks' in input &&
          typeof input.checks === 'number' && input.checks >= 2);
      },
      async execute({ key }) { return { fixtureReceipt: key }; }, // no publication or external write
      async reconcile() { return { status: 'unknown', reason: 'Offline action has no external ledger' }; }
    } }
  },
  async run(ctx) {
    const builder = await ctx.spawn('builder', 'private:builder');
    const draft = await ctx.send(builder, { id: 'draft', prompt: '[draft-delivery] 编写离线交付提案，输出 checks、summary JSON。',
      view: { goal: true }, verify: text => candidate(text).checks >= 0 });
    if (draft.status !== 'verified') return;
    const initial = candidate(draft.text);
    const triage = await ctx.run({ id: 'review', agent: reviewer, needs: ['draft'], view: { results: ['draft'] },
      prompt: '[review-delivery] 只输出 REWORK、ACCEPT、STOP 之一。只有完成至少两项检查才可 ACCEPT。',
      verify: text => text === 'REWORK' || text === 'STOP' || (text === 'ACCEPT' && initial.checks >= 2) });
    if (triage.status !== 'verified' || triage.text === 'STOP') {
      await ctx.conclude({ passed: false, output: { reason: '未通过离线复核' } });
      return;
    }
    const final = triage.text === 'REWORK' ? await ctx.send(builder, { id: 'rework', needs: ['draft', 'review'],
      prompt: '[rework-delivery] 在原会话补齐至少两项检查，以相同 JSON 格式提交。',
      verify: text => candidate(text).checks >= 2 }) : draft;
    if (final.status !== 'verified') return;
    const report = candidate(final.text);
    await ctx.artifact('candidate', report);
    await ctx.evidence('verified-candidate', { source: { kind: 'step', id: final.id }, data: report });
    const receipt = await ctx.action({ id: 'record-candidate', action: 'private:record', input: report,
      approval: { message: '确认登记此离线提案（不会发布）' } });
    await ctx.evidence('registration', { source: { kind: 'action', id: 'record-candidate' }, data: receipt.output });
    await ctx.conclude({ passed: true, output: { ...report, reworked: final.id === 'rework', receipt: receipt.output },
      evidence: ['verified-candidate', 'registration'] });
  }
} satisfies Workflow;
