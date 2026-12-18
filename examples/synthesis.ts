import { extension, type Agent, type Workflow } from '../src/index.ts';

const analyst: Agent = { name: 'analyst', instructions: '严格基于输入陈述事实；不确定处要注明。' };
const editor: Agent = { name: 'editor', instructions: '整理材料，按当前任务指定的格式回答。' };

const synthesis: Workflow = {
  name: 'synthesis', version: 1,
  async run(ctx) {
    const draft = await ctx.run({
      id: 'facts', agent: analyst, prompt: '提取输入里的主要事实。',
      view: { goal: true }, verify: text => text.trim().length > 0
    });
    if (draft.status !== 'verified') return;
    await ctx.run({
      id: 'edit', agent: editor, prompt: '将已提取事实整理为简短段落，必须以「摘要：」开头。',
      needs: ['facts'], view: { results: ['facts'] },
      timeoutMs: 90_000, recovery: { analysis: analyst, coordinator: editor, maxRetries: 1 },
      verify: text => /^摘要：\s*\S/u.test(text)
    });
  }
};

export default extension({ workflows: [synthesis] });
