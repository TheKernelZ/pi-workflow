# GT01 hand-frozen offline business oracle

Each row is evaluated separately in serial, old groups, and graph modes. Real writes to only temporary SQLite fixtures require a trusted approval, compare the frozen target and read back the effect. No credentials or real services. The controller releases two independently entered work reads in order A then B except `reverse`, which requires B then A. Serial therefore issues B then A for that fixture. Group and graph must actually have both entered before B is released. Conditional read omits B; do not emulate graph conditional/selected-needs in legacy: legacy closes the prior cohort and uses its accepted routing result to construct the next batch. Legacy always serializes the guarded write after accepted results; no graph claims, per-node graph events, or private graph views are emulated there. All provider tasks have an empty tool allow-list; effects are action-only.

| Domain | Frozen fact A | Frozen fact B | Normal / retry / reverse decision and authorized write | Conditional (B absent) |
|---|---|---|---|---|
| DX | `prefill:line-P` | `decode:line-D` | `CONFIRMED`; archive rev 7 and publish rev 7 only after independent readback of P and D | `INCONCLUSIVE`; preserve P, no knowledge publication / no Action |
| FX | `page:reviewed` | `cpu:checkout-ok` | `READY`; exact reviewed `candidate` updates simulated `ref:parent` to `ref:candidate` after all seeded diff pages are read | `HOLD`; retain review page alone, no write or approval |
| PX | `A:100` | `B:95` | `PROMOTE`; 1,000:1,000, matched slot/workload, restored and correct, 5% improvement over 2% minimum and 1% noise; CAS simulated best `parent` to `candidate` after approval | `NO_COMPARISON`; no write or approval |

| Variant | Preflight/root | Verified business evidence in stable order | Provider calls / retries | Approval/effect | Failure classification |
|---|---|---|---|---|---|
| normal | both | A,B | 3 / 0 | 1 / 1 | none |
| conditional | only-A | A | 2 / 0 | 0 / 0 | missing-B |
| retry | first root invalid, one real analysis and retry decision, then both | A,B | 6 / 1 | 1 / 1 | recovered-invalid-preflight |
| reverse | both | A,B despite B-first delivery | 3 / 0 | 1 / 1 | none |

All runs complete with the stated business decision (a hold is a completed read-only inquiry, not a promotion). Reopening a terminal result cannot repeat the reads or write. Expected provenance is the exact accepted A/B Step or generation/position/node/digest, plus verified exact approval and external effect receipt when applicable. The fixture oracle is independent of adapter output and other modes: none can prove the others correct merely by agreeing.
