import { boundedText, json, key, signature } from './data.ts';
import type { Replay } from './replay.ts';
import type { Conclusion, EvidenceRecord, EvidenceSource, Json, State } from './types.ts';

function evidenceSource(run: State, source: EvidenceSource): EvidenceSource {
  if (source.kind === 'external') return source;
  if (source.kind === 'graph') {
    const graph = run.graphs?.find(item => item.position === source.position && item.generation === source.generation);
    const node = graph?.nodes.find(item => item.key === source.node);
    if (node?.status !== 'verified' || node.evidence?.digest !== source.digest) throw new Error('Unverified graph evidence');
    return source;
  }
  const { id } = source;
  const valid = source.kind === 'step' ? run.steps.some(item => item.id === id && item.status === 'verified') :
    source.kind === 'artifact' ? run.artifacts?.some(item => item.id === id) :
    source.kind === 'action' ? run.actions?.some(item => item.id === id && item.status === 'completed') :
    source.kind === 'wait' ? run.waits?.some(item => item.id === id && item.response?.type === 'answer') : false;
  if (!valid) throw new Error('Unknown or unverified evidence source: ' + id);
  return { kind: source.kind, id };
}

export function records(replay: Replay) {
  return {
    get(id: string) {
      return replay.atomic('get', key(id), signature(id), run => run.values && Object.hasOwn(run.values, id) ? run.values[id] : undefined);
    },
    async set(id: string, value: Json) {
      const data = json(value);
      await replay.atomic('set', key(id), signature(data), run => {
        run.values ??= {};
        if (!Object.hasOwn(run.values, id) && Object.keys(run.values).length === 64) throw new Error('State key limit (64)');
        run.values[id] = data;
        return undefined;
      });
    },
    artifact(id: string, value: Json) {
      const data = json(value, 64 * 1024);
      return replay.atomic('artifact', key(id), signature(data), run => {
        run.artifacts ??= [];
        if (run.artifacts.some(item => item.id === id)) throw new Error('Duplicate artifact: ' + id);
        const artifact = { id, data };
        run.artifacts.push(artifact);
        return artifact;
      });
    },
    readArtifact(id: string) {
      return replay.atomic('readArtifact', key(id), signature(id), run => run.artifacts?.find(item => item.id === id));
    },
    evidence(id: string, evidence: Omit<EvidenceRecord, 'id'>) {
      const data = json(evidence.data);
      const { kind } = evidence.source;
      const source = kind === 'graph' ? { kind, position: evidence.source.position, node: evidence.source.node,
        generation: evidence.source.generation, digest: evidence.source.digest } : kind === 'external' ? { kind, reference: boundedText(evidence.source.reference, 1000, 'evidence reference') } :
        { kind, id: key(evidence.source.id) };
      return replay.atomic('evidence', key(id), signature({ source, data }), run => {
        run.evidence ??= [];
        if (run.evidence.some(item => item.id === id)) throw new Error('Duplicate evidence: ' + id);
        const record = { id, source: evidenceSource(run, source), data };
        run.evidence.push(record);
        return record;
      });
    },
    async conclude(conclusion: Conclusion) {
      const { passed, evidence = [] } = conclusion;
      if (typeof passed !== 'boolean' || !Array.isArray(evidence) || evidence.length > 64 ||
        new Set(evidence).size !== evidence.length) throw new Error('Invalid business conclusion');
      const data = { passed, output: json(conclusion.output), evidence: evidence.map(key) };
      await replay.atomic('conclude', 'conclusion', signature(data), run => {
        if (run.conclusion) throw new Error('Business conclusion already recorded');
        if (data.evidence.some(id => !run.evidence?.some(item => item.id === id))) throw new Error('Unknown conclusion evidence');
        run.conclusion = run.format === 'graph-v1' && run.graphs?.some(item => !item.passed) ? { ...data, passed: false } : data;
        return undefined;
      });
    }
  };
}
