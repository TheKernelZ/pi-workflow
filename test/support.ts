import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { TestContext } from 'node:test';
import { createModels } from '@earendil-works/pi-ai/models';
import { fauxProvider, fauxAssistantMessage, type FauxResponseStep } from '@earendil-works/pi-ai/providers/faux';

export const model = { provider: 'faux', modelId: 'faux-1' };
export const agent = { name: 'researcher', instructions: 'Only report supported findings.' };
export const reply = fauxAssistantMessage;

export function scripted(...responses: FauxResponseStep[]) {
  const models = createModels();
  const faux = fauxProvider({ models: [{ id: 'faux-1' }, { id: 'faux-2' }] });
  faux.setResponses(responses);
  models.setProvider(faux.provider);
  return { models, model, faux };
}

export function temp(t: TestContext) {
  const directory = mkdtempSync(join(tmpdir(), 'pi-workflow-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  return directory;
}
