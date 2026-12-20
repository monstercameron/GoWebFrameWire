# Issue #83: semantic retrieval evaluation

**Decision: stop before selecting an index or adding a Wire retrieval API; permit a separately owned prototype with authoritative rechecks.** This review found no retrieval backend, embedding model or delayed-index experiment in the repository. Issue #67 remains open, and the v1 plan keeps semantic retrieval outside the release result.

## Evidence from the current repository

- `docs/agent-workflows.md` calls for an optional index updated from versioned outbox jobs, tenant/access filtering before retrieval, a current-record recheck before disclosure and dropping stale or deleted records.
- The v1 plan defines ordered outbox events and durable jobs, but those contracts do not themselves establish semantic ranking quality, indexing lag, or stale-result safety in a retrieval system.
- No embedding model, vector index adapter, retrieval fixture or revision-change experiment exists in this checkout. Therefore there are no measured lag or before/after relevance results, and no test has exercised revocation/deletion during delayed indexing.

## Acceptance-item assessment

| Acceptance item | Finding |
| --- | --- |
| Measure indexing lag and compare results before/after a revision change | Not measured. There is no index or representative corpus/model in the repository. |
| Revoke access or delete records during delayed indexing; prevent stale private content reaching caller/model | The design requires authoritative rechecks and stale/deleted result removal, but this has not been implemented or exercised against delayed index updates. |
| Record compatibility cost and go/stop decision | Decision recorded here. Do not select a backend or add a Wire retrieval API yet. |

## Compatibility and cost

Semantic quality depends on application data, embedding model/version, chunking and query distribution, so Wire cannot promise relevance generically. An external index introduces model and provider cost, versioned re-embedding, deletion propagation, tenant filtering and outage handling. Index filters are not an authorization boundary: every candidate must be checked against the current authoritative record and access policy before any text reaches a caller or model. A stale index may reduce recall but must never disclose stale private content.

## Next experiment

In an application-owned fixture, use a small versioned corpus with recorded expected results and a pinned embedding model/index. Feed create, update, revoke and delete changes through versioned jobs. Measure commit-to-index lag and compare result quality before and after a controlled revision change. Pause a job, revoke access or delete a record, then issue retrieval before and after catch-up. Verify authoritative rechecks suppress all stale/private text from both caller and model context. Include tenant-crossing queries, index outage, retry and duplicate job delivery. Report quality and lag separately; do not treat the index as authoritative storage.

**Conclusion:** go only for an application-specific prototype with authoritative rechecks and deletion tests; stop for a shared Wire API/backend choice now. Quantitative and stale-content acceptance items remain open.
