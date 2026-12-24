import { appendFileSync, readFileSync } from 'node:fs';
import type { ExtensionAPI, ModelRegistry } from '@earendil-works/pi-coding-agent';
import { fauxAssistantMessage, fauxProvider, fauxToolCall } from '@earendil-works/pi-ai/providers/faux';

export default function provider(pi: ExtensionAPI) {
  const fake = fauxProvider();
  const file = process.env.TEST_OBSERVATION_PROBE;
  const probe = file ? JSON.parse(readFileSync(file, 'utf8')) as { part: string; marker: string; trace: string } : undefined;
  fake.setResponses(Array.from({ length: 10 }, () => async (ctx, options) => {
    if (process.env.TEST_GRAPH_TRACE) appendFileSync(process.env.TEST_GRAPH_TRACE, 'turn\n');
    const text = JSON.stringify(ctx.messages);
    if (probe?.part === 'prompt' && text.includes('OB_PRIVATE_')) {
      const message = ctx.messages.findLast(item => item.role === 'user');
      const content = message && typeof message.content === 'string' ? message.content : JSON.stringify(message?.content);
      if (content.includes(probe.marker) || content.includes(JSON.stringify(probe.marker).slice(1, -1))) appendFileSync(probe.trace, 'prompt seen\n');
    }
    if (probe?.part === 'tool-input' && !ctx.messages.some(item => item.role === 'toolResult')) {
      return fauxAssistantMessage(fauxToolCall('lookup', { payload: probe.marker }), { stopReason: 'toolUse' });
    }
    if (probe?.part === 'output') return fauxAssistantMessage(probe.marker);
    if (process.env.TEST_HOLD === 'yes' && text.includes('park-me')) {
      await new Promise<void>(resolve => options?.signal?.addEventListener('abort', () => resolve(), { once: true }));
    }
    const content = ctx.messages.findLast(message => message.role === 'user')?.content;
    const prompt = typeof content === 'string' ? content : content?.flatMap(block => block.type === 'text' ? [block.text] : []).join('') ?? '';
    if (prompt.includes('[draft-delivery]')) return fauxAssistantMessage(text.includes('OFFLINE-DELIVERY-ROLE') &&
      text.includes('OFFLINE-CHECKLIST-SKILL') ? '{"checks":1,"summary":"offline draft"}' : 'missing role or Skill');
    if (prompt.includes('[review-delivery]')) return fauxAssistantMessage('REWORK');
    if (prompt.includes('[rework-delivery]')) return fauxAssistantMessage(text.includes('offline draft') ?
      '{"checks":2,"summary":"reworked fixture"}' : 'missing prior draft');
    if (prompt.includes('[diagnosis-hypothesis]')) return fauxAssistantMessage('NEED-MEASUREMENT');
    if (prompt.includes('[diagnosis-interpret]')) return fauxAssistantMessage(text.includes('NEED-MEASUREMENT') ?
      (prompt.includes('"lagMs":42') && prompt.includes('"samples":3') ? 'SUPPORTED' : 'NOT-SUPPORTED') : 'missing prior hypothesis');
    return fauxAssistantMessage(text.includes('摘要：') ? '摘要：OFFLINE-OK' : 'OFFLINE-OK');
  }));
  type HostProvider = NonNullable<ReturnType<ModelRegistry['getRegisteredNativeProvider']>>;
  pi.registerProvider(fake.provider as unknown as HostProvider);
}
