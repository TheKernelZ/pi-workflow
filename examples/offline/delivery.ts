import { signature } from '../../src/data.ts';
import type { Action, GraphActionContext, GraphActionNode, GraphNode, GraphResult, Json, Workflow } from '../../src/index.ts';
import { object, reduce, type OfflineTarget } from './support.ts';

type FunctionalReceipt = { checkout: string; tree: string; host: string; commands: string[];
  cpuReceipt: string; preTree: string; postTree: string };
type Preparation = { trigger: 'known' | 'unknown'; resource: 'independent' | 'shared';
  official: 'required' | 'unnecessary' | 'approved-skip'; skipAuthorized?: boolean };
type ImageReceipt = { base: string; tag: string; commit: string; imageId: string; smokeId: string; smoke: boolean };
type CPUOutcome = 'pass' | 'code_failure' | 'environment_failure';
type CPURetest = { outcome: CPUOutcome; reusePreviousMeasurement?: boolean } &
  Partial<Pick<FunctionalReceipt, 'checkout' | 'tree' | 'host' | 'commands' | 'preTree' | 'postTree'>>;
export type DeliveryFixture = { parent: string; tree: string; host: string; checkout: string; diff: string[]; reads: number[];
  plan: string[]; cpu: CPUOutcome; functionalTree: string; approve: boolean; losePush?: boolean;
  cpuRetest?: CPURetest; retest?: Partial<FunctionalReceipt>; image?: Partial<ImageReceipt>; prepare?: Preparation;
  evidence?: { cpu?: Json; review?: Json; approvalTree?: string } };
type Before = Partial<Record<'review' | 'cpu' | 'cpuRetest' | 'functional' | 'local' | 'reproduce' | 'implementationPlan' | 'testPlan',
  (context: GraphActionContext) => Promise<void>>>;

export function verifyFunctionalReceipt(value: Json, source: Json, tree: string, planHash: string) {
  const retest = object(value), cpu = object(source);
  return retest.checkout === cpu.checkout && retest.host === cpu.host && retest.tree === tree &&
    retest.preTree === tree && retest.postTree === tree && retest.cpuReceipt === cpu.receipt &&
    signature(retest.commands) === planHash;
}

export function deliveryEvidence(f: DeliveryFixture, sink: OfflineTarget, canRework = false) {
  const frozen = { parent: f.parent, tree: f.tree, host: f.host, checkout: f.checkout, diffHash: signature(f.diff), planHash: signature(f.plan),
    ref: 'refs/heads/fixture', base: 'offline-base', tag: 'offline-candidate' };
  const check = (v: Json | undefined) => Object.entries(frozen).every(([key, value]) => object(v)[key] === value);
  const command = { ...frozen, commands: f.plan };
  const measurement = (key: Json) => signature(['offline-cpu', key]);
  const validCPU = (value: Json, outcome: CPUOutcome, previous: Json = null) => {
    const { invocation, receipt, ...data } = object(value);
    return typeof invocation === 'string' && /^[a-f0-9]{64}$/.test(invocation) && check(value) &&
      data.outcome === outcome && data.previous === previous && data.measurement === measurement(invocation) &&
      data.preTree === frozen.tree && data.postTree === frozen.tree && signature(data.commands) === frozen.planHash &&
      receipt === signature(data);
  };
  const { outcome: repeatOutcome = 'environment_failure', reusePreviousMeasurement, ...repeatEnvironment } = f.cpuRetest ?? {};
  const measured = (key: string, previous?: Json) => {
    const prior = previous === undefined ? undefined : object(previous);
    const data = { ...command, outcome: prior ? repeatOutcome : f.cpu, preTree: f.tree, postTree: f.tree,
      ...(prior ? repeatEnvironment : {}), previous: prior?.receipt ?? null,
      measurement: prior && reusePreviousMeasurement ? prior.measurement : measurement(key) };
    return { ...data, receipt: signature(data), invocation: key };
  };
  const verifyFunctional = (value: Json, source: Json) => verifyFunctionalReceipt(value, source, frozen.tree, frozen.planHash);
  const reviewDiff = (tree: string, reviewKey: string) => {
    const pages = new Map<number, string>();
    for (const index of f.reads) {
      const line = sink.readDiff(tree, index, reviewKey);
      if (line !== undefined && index < f.diff.length && !line.includes('\0') &&
        !/^(?:GIT binary patch|Binary files .* differ)(?:\r?\n|$)/m.test(line)) pages.set(index, line);
    }
    const reconstructed = [...pages.entries()].sort(([a], [b]) => a - b).map(([, line]) => line);
    const diffHash = signature(reconstructed);
    const fact = { tree, reviewKey, diffHash, covered: pages.size, complete: tree === f.tree &&
      pages.size === f.diff.length && diffHash === frozen.diffHash && sink.hasDiffDomain(tree, f.diff.length) };
    // Submitted evidence cannot supplement pages that were not actually read.
    return f.evidence?.review === undefined || signature(f.evidence.review) === signature(fact) ? fact : { ...fact, complete: false };
  };
  const functional = (input: Json) => {
    const source = object(input);
    return { checkout: source.checkout, tree: source.tree, host: source.host, commands: source.commands,
      cpuReceipt: source.receipt, preTree: f.functionalTree, postTree: f.functionalTree, ...f.retest };
  };
  const deliveryDecision = (cpuResult: Json, reviewResult: Json, functionalResult?: Json) => {
    const cpu = object(cpuResult), review = object(reviewResult);
    const rework = canRework && cpu.outcome === 'code_failure';
    const deliver = cpu.outcome === 'pass' && f.approve === true && (f.evidence?.approvalTree ?? f.tree) === f.tree &&
      functionalResult !== undefined && verifyFunctional(functionalResult, cpuResult) && review.tree === f.tree && typeof review.reviewKey === 'string' &&
      review.complete === true && review.covered === f.diff.length && review.diffHash === frozen.diffHash;
    return { ...frozen, ok: rework || deliver, deliver };
  };
  const commit = (v: Json) => ({ ...frozen, ok: check(v) && sink.ref('staged') === frozen.tree &&
    sink.update('parent', f.parent, f.tree), sha: f.tree });
  const push = (v: Json) => ({ ...frozen, sha: f.tree, ok: check(v) && object(v).sha === f.tree && sink.update('remote', f.parent, f.tree) });
  const image = (v: Json) => {
    const expected = signature(['image', frozen.base, frozen.tag, f.tree]);
    const receipt: ImageReceipt = { base: frozen.base, tag: frozen.tag, commit: f.tree, imageId: expected, smokeId: expected, smoke: true, ...f.image };
    return { ...receipt, ok: check(v) && object(v).sha === f.tree && sink.ref('remote') === f.tree &&
      receipt.base === frozen.base && receipt.tag === frozen.tag && receipt.commit === f.tree && receipt.imageId === expected &&
      receipt.smokeId === receipt.imageId && receipt.smoke, deployed: false };
  };
  return { frozen, command, check, verifyFunctional, validCPU, repeatOutcome, measured, reviewDiff, functional, deliveryDecision, commit, push, image };
}

function deliveryPlan(f: DeliveryFixture, sink: OfflineTarget, before: Before, canRework: boolean, isRework: boolean) {
  const action = (id: string, prior: string, name: 'commit' | 'push' | 'image'): GraphActionNode => ({ id, kind: 'action', needs: ['F12'],
    ...(prior === 'F12' ? {} : { selectedNeeds: { nodes: [prior], allowEmpty: true } }),
    when: { node: 'F12', field: 'deliver', equals: true }, action: `private:${name}`,
    view: { results: { [prior]: true } }, approval: 'Approve simulated ' + name,
    input: ({ results }) => results[prior], verify: value => object(value).ok === true });
  const { frozen, command, check, verifyFunctional, validCPU, repeatOutcome, measured,
    reviewDiff, functional, deliveryDecision, commit, push, image } = deliveryEvidence(f, sink, canRework);
  const prep = f.prepare;
  const work = (id: string, name: string, needs: string[], input: GraphActionNode['input'], verify: GraphActionNode['verify'], approval?: string): GraphActionNode =>
    ({ id, kind: 'action', action: `private:${name}`, needs, input, verify, approval,
      view: { results: Object.fromEntries(needs.map(dep => [dep, true])) } });
  const implementation = work('F08', 'implementation', ['F06', 'F07'], isRework ?
    ({ input, results }) => ({ ...results, expectedPrepared: object(input).expectedPrepared }) : ({ results }) => results,
    out => check(out) && object(out).written === true);
  if (isRework) implementation.view = { ...implementation.view, input: ['expectedPrepared'] };
  const preparation: GraphNode[] = prep ? [
    work('F02', 'local', ['F01'], f.checkout, out => object(out).trigger === 'identified'),
    work('F03', 'upstream', ['F01'], f.parent, out => object(out).version === f.parent),
    work('F04', 'reproduce', prep.trigger === 'known' ? ['F01'] : ['F02'], f.checkout,
      out => object(out).reproduced === true),
    prep.official === 'required' ? work('F05', 'official', ['F04'], { host: f.host, parent: f.parent },
      out => object(out).status === 'required' && object(out).liveRequests === 0, 'Approve local official-response fixture') :
      reduce('F05', ['F04'], () => ({ status: prep.official, liveRequests: 0 }),
        () => prep.official === 'unnecessary' || prep.skipAuthorized === true),
    work('F06', 'implementation-plan', ['F02', 'F03', 'F05'], ({ results }) => results,
      out => object(out).parent === f.parent && object(out).trigger === 'identified'),
    work('F07', 'test-plan', ['F02', 'F03', 'F05'], ({ results }) => results,
      out => object(out).planHash === frozen.planHash && object(out).parent === f.parent),
    implementation
  ] : [
    reduce('F02', ['F01'], () => 'local'), reduce('F03', ['F01'], () => 'offline-upstream'),
    reduce('F04', ['F01'], () => 'reproduced'), reduce('F05', ['F04'], () => ({ status: 'not-applicable', liveRequests: 0 })),
    reduce('F06', ['F02', 'F03', 'F05'], () => ({ plan: 'implement' })), reduce('F07', ['F02', 'F03', 'F05'], () => f.plan),
    reduce('F08', ['F06', 'F07'], () => frozen)
  ];
  const nodes: GraphNode[] = [
    reduce('F01', [], () => ({ parent: f.parent, host: f.host })), ...preparation,
    { id: 'F09', kind: 'action', action: 'private:review', needs: ['F08'], input: f.tree,
      verify: value => typeof object(value).covered === 'number' },
    { id: 'F10', kind: 'action', action: 'private:cpu', needs: ['F08'], input: command, verify: value => validCPU(value, f.cpu) },
    { id: 'F10R', kind: 'action', action: 'private:cpu-retest', needs: ['F10'], when: { node: 'F10', field: 'outcome', equals: 'environment_failure' },
      approval: 'Approve a new CPU measurement in the original checkout after environment repair', view: { results: { F10: true } },
      input: ({ results }) => ({ ...command, previous: results.F10 }),
      verify: (value, { results }) => validCPU(value, repeatOutcome, object(results.F10).receipt) &&
        object(value).measurement !== object(results.F10).measurement },
    { ...reduce('F10S', ['F10'], ({ results }) => results.F10R ?? results.F10,
      (value, { results }) => results.F10R ? validCPU(value, repeatOutcome, object(results.F10).receipt) : validCPU(value, f.cpu)),
      selectedNeeds: { nodes: ['F10R'], allowEmpty: true }, view: { results: { F10: true, F10R: true } } },
    { id: 'F10H', kind: 'wait', wait: 'input', needs: ['F10S'], when: { node: 'F10S', field: 'outcome', equals: 'environment_failure' },
      message: 'CPU environment still unavailable; hand off for environment diagnosis or answer stop to close without delivery',
      verify: value => value === 'stop' },
    { id: 'F11', kind: 'action', action: 'private:functional', needs: ['F10S'], when: { node: 'F10S', field: 'outcome', equals: 'pass' },
      view: { results: { F10S: true } }, input: ({ results }) => results.F10S,
      verify: (value, { results }) => verifyFunctional(value, results.F10S) },
    { ...reduce('F12', ['F09', 'F10S'], ({ results }) => deliveryDecision(results.F10S, results.F09, results.F11),
      value => object(value).ok === true), selectedNeeds: { nodes: ['F11', 'F10H'], allowEmpty: true },
    view: { results: { F09: true, F10S: true, F11: true } } },
    action('F13', 'F12', 'commit'), action('F14', 'F13', 'push'), action('F15', 'F14', 'image')
  ];
  const actions: Record<string, Action> = {
      ...(prep ? {
        local: sink.action('local', () => ({ trigger: 'identified' }), { resource: 'source-checkout', resourceMode: 'read', beforeEffect: before.local }),
        upstream: sink.action('upstream', () => ({ version: f.parent }), { resourceMode: 'read' }),
        reproduce: sink.action('reproduce', () => ({ reproduced: true }),
          { resource: prep.resource === 'shared' ? 'source-checkout' : 'repro-checkout', beforeEffect: before.reproduce }),
        official: sink.action('official', () => ({ status: 'required', liveRequests: 0 }), { approval: true }),
        'implementation-plan': sink.action('implementation-plan', value => ({ parent: object(object(value).F03).version,
          trigger: object(object(value).F02).trigger }), { beforeEffect: before.implementationPlan }),
        'test-plan': sink.action('test-plan', value => ({ parent: object(object(value).F03).version, planHash: signature(f.plan) }),
          { beforeEffect: before.testPlan }),
        implementation: sink.action('implementation', value => {
          const update = object(value), expected = isRework ? update.expectedPrepared : f.parent;
          return { ...frozen, written: object(update.F06).parent === f.parent && object(update.F07).planHash === frozen.planHash &&
            typeof expected === 'string' && sink.update('prepared', expected, f.tree) };
        })
      } : {}),
      review: sink.action('diff-review', (input, ctx) => reviewDiff(String(input), ctx.key), { beforeEffect: before.review }),
      cpu: sink.action('cpu-checkout', (_input, ctx) => {
        const supplied = f.evidence?.cpu;
        if (supplied === undefined) return measured(ctx.key);
        return { ...(supplied && typeof supplied === 'object' && !Array.isArray(supplied) ? supplied : {}), invocation: ctx.key };
      }, { beforeEffect: before.cpu }),
      'cpu-retest': sink.action('cpu-checkout', (input, ctx) => measured(ctx.key, object(input).previous),
        { approval: true, beforeEffect: before.cpuRetest }),
      functional: sink.action('functional', functional, { beforeEffect: before.functional, resource: 'cpu-checkout' }),
      commit: sink.action('commit', commit, { approval: true }),
      push: sink.action('push', push, { approval: true, loseResponse: f.losePush, verifyReadBack: v => check(v) && object(v).ok === true &&
        sink.ref('remote') === object(v).sha }),
      image: sink.action('image', image, { approval: true })
  };
  return { actions, nodes };
}

/** All checkout, diff, repair, ref and image operations in this adapter are local fixtures. */
export function offlineDelivery(f: DeliveryFixture, sink: OfflineTarget, before: Before = {}): Workflow {
  return offlineDeliveryRework([f], sink, before);
}

export function offlineDeliveryRework(fixtures: readonly DeliveryFixture[], sink: OfflineTarget, before: Before = {}): Workflow {
  const reworkLimit = 2;
  const permitted = structuredClone(fixtures.slice(0, 1 + reworkLimit));
  if (!permitted.length || new Set(permitted.map(f => f.tree)).size !== permitted.length ||
    permitted.some(f => f.parent !== permitted[0].parent || f.checkout !== permitted[0].checkout || f.host !== permitted[0].host)) {
    throw new Error('Rework requires distinct trees of one local owner and checkout');
  }
  const actions: Record<string, Action> = {};
  const plans = permitted.map((f, i) => {
    const plan = deliveryPlan(f, sink, before, i + 1 < permitted.length, i > 0);
    // Register each candidate's trusted adapter closure before replay begins.
    const suffix = i === 0 ? '' : `-revision-${i + 1}`;
    for (const [name, action] of Object.entries(plan.actions)) actions[name + suffix] = action;
    return plan.nodes.map(node => node.kind === 'action' ? { ...node, action: (node.action + suffix) as GraphActionNode['action'] } : node);
  });
  return { name: 'offline-delivery', version: 2, graphFormat: 1,
    uses: { actions: Object.keys(actions).map(key => `private:${key}` as const) }, resources: { actions }, async run(ctx) {
      let result: GraphResult | undefined;
      let outcome: Json = null, tree = '', rework = 0;
      let expectedPrepared = permitted[0].parent;
      for (let i = 0; i < permitted.length; i++) {
        const f = permitted[i]; tree = f.tree; rework = i;
        result = await ctx.graph({ id: 'delivery', version: 2, generation: i + 1,
          input: i > 0 && f.prepare ? { ...f, expectedPrepared } : f, nodes: plans[i] });
        const prepared = result.nodes.find(node => node.id === 'F08');
        // Fold only the verified adapter write, including on replay; live prepared != expected is a CAS failure.
        if (f.prepare && prepared?.status === 'verified' && object(prepared.output).written === true) expectedPrepared = f.tree;
        const cpu = result.nodes.find(node => node.id === 'F10S');
        outcome = cpu?.status === 'verified' ? object(cpu.output).outcome : 'untrusted-cpu';
        if (outcome !== 'code_failure' || !result.passed) break;
      }
      const bounded = outcome === 'code_failure' && rework === reworkLimit;
      await ctx.conclude({ passed: result!.passed, output: { tree, outcome, rework, bounded } });
    } };
}
