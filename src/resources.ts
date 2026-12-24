import { dirname, join, resolve } from 'node:path';
import type { ToolRegistration } from '@earendil-works/pi-durable';
import { boundedText, signature, timeout } from './data.ts';
import { localDefinition } from './discovery.ts';
import { readText, resourceName } from './paths.ts';
import type { Action, Agent, AgentSpec, Options, Recovery, RecoverySpec, ResourceRef, Resources, Workflow } from './types.ts';

const thinking = new Set(['off', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max']);

function own<T>(entries: Readonly<Record<string, T>> | undefined, name: string) {
  return entries && Object.hasOwn(entries, name) ? entries[name] : undefined;
}

export function resources(options: Options, workflow: Workflow) {
  const local = localDefinition(workflow);
  const sourceHash = local?.fingerprint();
  const registries: Record<'private' | 'shared', { values?: Resources; directory?: string }> = {
    private: { values: workflow.resources, directory: local ? local.privateResources : workflow.resourceDirectory },
    shared: { values: options.resources, directory: local ? local.sharedResources : options.resourceDirectory }
  };
  const roles = new Map<ResourceRef, Agent>();
  const skills = new Map<ResourceRef, string>();
  const policies = new Map<ResourceRef, Recovery>();
  const actions = new Map<ResourceRef, Action>();

  function selection(kind: keyof Resources) {
    const refs = workflow.uses?.[kind] ?? [];
    if (!Array.isArray(refs) || refs.length > 64 || new Set(refs).size !== refs.length) {
      throw new Error('Invalid or duplicate resource selection: ' + kind);
    }
    return refs.map((ref: ResourceRef) => {
      const match = /^(private|shared):(.+)$/.exec(ref);
      if (!match || !resourceName.test(match[2])) throw new Error('Expected a scoped resource: ' + ref);
      const { values, directory } = registries[match[1] as 'private' | 'shared'];
      return {
        ref, name: match[2], values,
        markdown(...parts: string[]) {
          if (!directory) throw new Error('Missing resource: ' + ref);
          const base = resolve(directory);
          return readText(local?.root ?? dirname(base), join(base, ...parts), 32 * 1024);
        }
      };
    });
  }

  function selected<T>(map: Map<ResourceRef, T>, ref: ResourceRef, kind: string): T {
    const value = map.get(ref);
    if (value === undefined) throw new Error('Unselected ' + kind + ': ' + ref);
    return value;
  }

  function resolveAgent(spec: AgentSpec): Agent {
    if (typeof spec === 'string') return selected(roles, spec, 'role');
    const name = boundedText(spec?.name, 80, 'Agent name');
    const instructions = boundedText(spec.instructions, 64000, 'Agent instructions');
    const { model, thinkingLevel, tools, skills: inject = [] } = spec;
    if (model) {
      boundedText(model.provider, 128, 'provider');
      boundedText(model.modelId, 256, 'model ID');
    }
    if (thinkingLevel !== undefined && !thinking.has(thinkingLevel)) throw new Error('Invalid thinking level');
    if (tools && (!Array.isArray(tools) || tools.length > 64 || new Set(tools).size !== tools.length)) {
      throw new Error('Invalid Agent tools');
    }
    if (!Array.isArray(inject) || inject.length > 16 || new Set(inject).size !== inject.length) throw new Error('Invalid Agent Skills');
    const text = [instructions, ...inject.map(ref => 'Skill ' + ref + ':\n' + selected(skills, ref, 'Skill'))].join('\n\n');
    return {
      name, instructions: boundedText(text, 64000, 'combined Agent instructions'),
      model: model && { provider: model.provider, modelId: model.modelId }, thinkingLevel,
      tools: tools && [...tools]
    };
  }

  function resolveRecovery(spec: RecoverySpec | ResourceRef | undefined): Recovery | undefined {
    if (!spec) return undefined;
    if (typeof spec === 'string') return selected(policies, spec, 'policy');
    return { ...spec, analysis: resolveAgent(spec.analysis), coordinator: resolveAgent(spec.coordinator) };
  }

  for (const item of selection('skills')) {
    const text = own(item.values?.skills, item.name) ?? item.markdown('skills', item.name, 'SKILL.md');
    skills.set(item.ref, boundedText(text, 32768, 'Skill ' + item.ref));
  }
  for (const item of selection('roles')) {
    const role = own(item.values?.roles, item.name);
    roles.set(item.ref, resolveAgent(!role || 'markdown' in role ? {
      ...role, name: item.name, instructions: item.markdown('roles', item.name + '.md')
    } : role));
  }
  for (const item of selection('policies')) {
    const policy = own(item.values?.policies, item.name);
    if (!policy) throw new Error('Missing policy: ' + item.ref);
    policies.set(item.ref, resolveRecovery(policy)!);
  }
  for (const item of selection('actions')) {
    const action = own(item.values?.actions, item.name);
    if (!action || !Number.isSafeInteger(action.version) || action.version < 1 ||
      typeof action.execute !== 'function' || typeof action.reconcile !== 'function' ||
      (action.validate !== undefined && typeof action.validate !== 'function') ||
      (action.requiresApproval !== undefined && typeof action.requiresApproval !== 'boolean')) {
      throw new Error('Missing or invalid Action: ' + item.ref);
    }
    if (action.timeoutMs !== undefined) timeout(action.timeoutMs);
    actions.set(item.ref, { ...action, execute: action.execute, reconcile: action.reconcile, validate: action.validate });
  }

  const available = options.readOnlyTools ?? [];
  return {
    fingerprint: signature({ sourceHash, roles: [...roles], skills: [...skills], policies: [...policies], actions: [...actions], available }),
    agent: resolveAgent, recovery: resolveRecovery,
    action: (ref: ResourceRef) => selected(actions, ref, 'Action'),
    tools(agent: Agent, allow?: readonly string[]) {
      return (agent.tools ?? []).map(name => {
        const tool = available.find(item => item.name === name);
        if (!tool || !Array.isArray(allow) || !allow.includes(name)) throw new Error('Tool denied: ' + name);
        return tool;
      }) satisfies ToolRegistration[];
    }
  };
}

export type ResolvedResources = ReturnType<typeof resources>;
