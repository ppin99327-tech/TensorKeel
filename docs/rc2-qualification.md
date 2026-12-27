# 1.0.0-rc2 enterprise qualification scope (private source candidate)

RC2 is an unpublished source candidate, not a production certificate, commercial clearance, or public release. RC1 source SHA-256: `1119fe480a364aa61178371362249b66f3378d721399a38430c7aeb43dc86b66`. RC1's exact batched local regression passed 582 execution instances (578 distinct, one environment skip resolved by actual PG fixture). Those results are historical for RC2.

## Four core directions

- **Scheduling:** workload-aware application-level admission and dispatch, tenant budget, reviewed pressure and topology indicators. Strict predispatch capacity and freshness recheck cannot establish global GPU capacity reservation or guarantee physical utilization.
- **Fault continuity:** durable quarantine session tombstones across Hub replicas; repaired workers must enroll with a new session. Actual PG fixture checks receipt fencing, safe deterministic retry and duplicate accounting. Physical GPU, rack, power and network failure injection remains outstanding.
- **KV Cache:** recognized invalid samples fail closed; occupancy aliases combine conservatively, stale reservations refused before sending data. Locality remains an advisory tenant-scoped hint, not tensor sharing, transparent memory swap or hard GPU partition.
- **Resource governance:** separate static job and serving receipt snapshots. Exact ledger counts do not imply actual compute consumption. Configured-rate wall-time costs are estimates; historical physical GPU/serving cost and actual savings are unknown. Bounded result coverage and current self-reported GPU telemetry are explicit.

## Qualification

1. Validate exact reviewed source archive, reproducibility and fresh regression in actual PG17/18, Kube API and CPU reference.
2. Verify actual loopback HTTP resource accounting, role authorization, bounded aggregation, missing data and negative cases. Distinguish actual telemetry from synthetic fixtures.
3. Verify 128 logical CPU slots and time-driven 600-second private PostgreSQL soak with compound logical fault injection; prior RC1 evidence is not RC2 evidence.
4. Verify desktop/mobile four-language UI via actual browser, default English, permission-denied and failure states.
5. Separately qualify immutable published engine/OCI images, latest single-card CUDA and multi-card/multi-node physical NVIDIA hardware, RDMA, real workload TTFT/latency/throughput, fault domains, and independently measured GPU cost. No production claim until proven.
6. Independently review rights, third-party notices, market-specific FTO, source provenance and user approval before public publication or commercial operation.

No HAMi, MIG/MPS, CUDA interception, transparent VRAM swap, or hard physical VRAM isolation. Any physical measurements must be labeled with exact source/image, device and scope.

## Release packaging and upstream dependency gate follow-up (R13)

R13 preserves the RC2 runtime version and core execution source. It corrects the CI source-packaging version and adds a cross-document version consistency regression. The distributed image repair lock updates filelock from 4.2.1 to the officially published, hash-verified 4.6.1 wheel; the 17/17 official PyPI version/hash review after the targeted update identifies one remaining active advisory (Pillow 13.0.0, GHSA-rr9w-vmjp-9cg9 / CVE-2026-137940, medium severity; no fixed published release at review time). This is a metadata/advisory result, not a new OCI scan. The strict all-active-advisory gate must remain blocked; do not distribute the affected managed image or override the dependency gate. Earlier OCI image evidence remains historical. See the [current frozen R13 GPU and non-GPU acceptance record](rc2-release-notes.md) for exact bounded physical GPU results; the strict image and rights gates remain separate.

Acceptance evidence tied to an earlier source archive must be kept with that archive's digest. The exact 40-file CPU/PG soak source closure must be byte-compared before reusing its scope; source/archive identity and all hosted CI/OCI qualifications remain separate.
