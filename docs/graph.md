# Graph journal (opt-in)

Use a trusted TypeScript `Workflow` with `graphFormat: 1`; do not change the format of an existing workflow version. Graph runs use a separate `graph-v1.sqlite`, not an old journal under a new interpretation. Await each outer operation in sequence, including `ctx.graph`. A graph may run independent nodes concurrently; `ctx.parallel` is still a barrier with the original semantics.

```ts
const result = await ctx.graph({
  id: 'check', version: 1, generation: 1,
  nodes: [
    { id: 'prepare', kind: 'reduce', reduce: () => ({ ready: true }), verify: value => value !== null },
    { id: 'read', kind: 'agent', agent: { name: 'inspector', instructions: 'Return READY when verified.' },
      prompt: 'Read the verified readiness flag.', needs: ['prepare'],
      view: { results: { prepare: ['ready'] } }, verify: value => value === 'READY' }
  ]
});
await ctx.conclude({ passed: result.passed, output: null });
```

`needs` is not a read grant. Explicit `view` fields are the only data projected from verified dependencies. `when` selects on a required dependency; `selectedNeeds` is an explicit selection-aware join. `expand` uses a declared maximum and a sorted, persisted key list. Required nodes cannot consume an unselected dependency. A verifier must certify the output, not merely execution. Use version changes for semantics captured in trusted closures (even if function source is unchanged).

Graph Actions require a separately registered `Action.graph` adapter, an explicit host `initializeGraphCoordination` enrollment in a trusted local directory, and a canonical resource resolver that proves common arbitration. The grant and intent bind both the adapter's necessary targets and the complete lock set. A rejection is scoped to the Action and the necessary canonical keys, so extra locks or new input values do not bypass it.

The adapter must use the fixed physical object identified by `context.requiredClaims` and enforce `authorized()` at the executor immediately before the effect. Do not resolve an alias again to select the object after checking the fence. Read-back must use the original key/token and prove safety before the engine releases the grant. Losing the target fence is not proof that an existing intent did nothing. An absent or ambiguous receipt is not permission to resend or delete a lock. Keep old and new participants off the same resource unless all use a shared trusted arbitration protocol. This is a same-machine process-crash design, not a crash-consistent distributed transaction.

Responses are recorded separately from activation. A rejection applies to the same Action and necessary targets in the current and later graphs of this run. Matching work with no committed intent cannot start; a rejection does not undo an existing intent.

`/workflow status`, `watch`, `events`, and `unwatch` use the graph's redacted projection; a file-based view is non-live and does not acquire the run lock. Queue observations distinguish an observed resource ticket from total or per-kind budget limits. If the workflow waits outside the graph, `outerWait` shows only its reply kind, key, answer state and next command. For a current graph target, `cancel-node` takes position, generation, node key and revision. Raw `Workflows.status` and explicit result/approval paths are privileged; do not forward their contents to public observers.

`examples/offline` contains local fixture adapters only. They do not call external services, perform real commits/pushes or deploy artifacts. No business entry is enabled. Passing targeted tests does not authorize graph writes or a rollout; use the approved matrix and independent review.

`Workflows.withdrawGraphQueue(runId)` is a local host maintenance operation: it acquires the previous writer's run lock and deletes only still-queued tickets with no authorization. It cannot revoke a grant. `clearGraphIsolation` is separate from resume and requires a configured trusted verifier and a proof bound to the original owner, key, claims, and authorization. Clearing a resource does not turn a blocked node into a success or authorize resending its Action.

The observer uses a single in-flight poll per subscription. Late and duplicate snapshots never roll its cursor back; when a projected suffix no longer joins the cursor, the newest snapshot replaces that suffix. Session shutdown disarms the UI subscription and its journal projection. Background graph failures in Pi emit a generic interruption notice; raw run state and privileged reads are not observation exports.

The offline business examples also exercise gates that are deliberately outside the engine. Delivery verifies shards read in the current review, not a tree's cumulative reads. A verified CPU environment failure waits for approval of a new, separately identified measurement in the same checkout; repeated environment failure waits for manual disposition rather than spending code-rework budget. A verified code failure can lead to at most two new local candidates without granting publish permissions. The paired performance Action holds the slot through restoration and its optional same-contract repeat. Promotion also requires an explicit independent decision bound to the accepted candidate and measurement, followed by a separate operation approval. The detached evidence-pack example accepts only complete, fresh, same-tree receipts against its expected selection. This is a format and refusal demonstration, not an independent review or cutover authorization.
