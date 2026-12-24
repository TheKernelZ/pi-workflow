# GT01 frozen hand oracle — read-only engine slice

Every row runs against a newly created journal with the faux provider. Root X chooses the set; A and B have no effects or model tools. Evidence must belong to each independently verified originating step/node. No approvals or writes are permissible in this read-only sample. Legacy modes freeze the cohort before calling the per-step API; selected-needs, explicit graph result views, and graph event sequences are not emulated in those modes.

| Variant | Root output | A | B | Accepted evidence (in key order) | Total faux calls | Retries | Required release order |
| --- | --- | --- | --- | --- | --- | --- | --- |
| normal | all | a | b | X=all,A=a,B=b | 3 | 0 | A,B |
| conditional | subset | a | not selected | X=subset,A=a | 2 | 0 | A |
| retry | all after one bad result | a | b | X=all,A=a,B=b | 6 (X, analysis, decision, X, A, B) | 1 | A,B |
| reverse | all | a | b | X=all,A=a,B=b | 3 | 0 | B,A; serial deliberately orders B then A, group/graph hold both |

Applicable modes: serial, legacy groups, graph. All 12 must conclude `completed`, with zero extra calls on second resume. This fixture does not define the DX, FX, or PX business oracles.
