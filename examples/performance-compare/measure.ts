const baseline = [100, 102, 111];
const candidates = {
  improvement: [78, 82, 83],
  regression: [110, 125, 129]
};

function median(samples: readonly number[]) {
  return [...samples].sort((a, b) => a - b)[Math.floor(samples.length / 2)];
}

export function compare(regression: boolean) {
  const candidate = candidates[regression ? 'regression' : 'improvement'];
  const baselineMs = median(baseline);
  const candidateMs = median(candidate);
  return {
    baseline, candidate, baselineMs, candidateMs,
    changePercent: Math.round((candidateMs / baselineMs - 1) * 10000) / 100,
    accepted: candidateMs <= baselineMs * 0.95
  };
}
