import type { ExtensionAPI, ModelRegistry } from '@earendil-works/pi-coding-agent';
import { fauxAssistantMessage, fauxProvider } from '@earendil-works/pi-ai/providers/faux';

export default function provider(pi: ExtensionAPI) {
  const fake = fauxProvider();
  fake.setResponses(Array.from({ length: 10 }, () => async (ctx, options) => {
    const text = JSON.stringify(ctx.messages);
    if (process.env.TEST_HOLD === 'yes' && text.includes('park-me')) {
      await new Promise<void>(resolve => options?.signal?.addEventListener('abort', () => resolve(), { once: true }));
    }
    return fauxAssistantMessage(text.includes('摘要：') ? '摘要：OFFLINE-OK' : 'OFFLINE-OK');
  }));
  type HostProvider = NonNullable<ReturnType<ModelRegistry['getRegisteredNativeProvider']>>;
  pi.registerProvider(fake.provider as unknown as HostProvider);
}
