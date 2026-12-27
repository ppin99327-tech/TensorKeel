# 0.38.1 non-GPU release qualification

Development preview, source-only release candidate. No publication, no
third-party private source upload, no GPU allocation or hardware claim.

## Current evidence and scope

| Area | Evidence obtained | Important boundary |
|---|---|---|
| Control-plane and scheduler | Local 1/2/8/16/32/64/128 synthetic inventory, 251 real CPU reference receipts; 128-slot 4-round sustained load with 512 exact CPU receipts, duplicate checks and a Hub outage | Not 128 physical GPUs, not physical fault domains |
| Database availability | PostgreSQL 17.12 streaming synchronous primary/standby, operator stop/promotion, three Hubs, completed and in-flight receipts survive | Single computer; not CNPG or distributed HA |
| Heterogeneous scheduling | Real PostgreSQL regression tests across Hubs and independent CPU fixture engine processes | Model and device telemetry simulated, not vLLM or hardware isolation |
| Object storage | Real TLS S3Proxy 4.3.0, hash-locked dependencies; invalid CA/credentials/checksum rejected; one winner in eight concurrent creates; 512 actual CPU receipts/objects with PostgreSQL | Single service; no AWS or multi-endpoint consistency guarantee |
| Logical recovery | 33 actual PostgreSQL/S3 checks on disposable separate databases, including tamper detection, fencing, snapshot boundary and new job | No physical site or production PITR exercise |
| Monitoring | Prometheus 3.17.0, 31 rules and actual TLS scraping with two Hubs and PostgreSQL, 9 acceptance checks including one-Hub loss | Synthetic incident; no external alerts or physical sensors |
| Kubernetes | Real isolated API server v1.34.3 and etcd, Helm 3.18.6 install/upgrade/rollback/uninstall; 134-resource scale dry-run and 8-resource heterogeneous dry-run, including one GPU request | No kubelet, scheduler, Pods, operator or CNI in this run |
| UI | 72 actual Chromium view checks across four locales, two viewport sizes and nine pages plus eight model/slice search and lifecycle checks | Local demo inventory, not production SSO |
| Source delivery | Clean archive install and stopped CPU binary switch/rollback, receipt preservation; deterministic archive and explicit inventory | Not live database schema/policy migration |
| Dependency safety | Public exact-version PyPI advisory metadata checked for 38 candidate packages; vulnerable setuptools 78.1.0 replaced by reviewed 84.1.0 wheel hash. Alpine secdb checked eight selected pins | Not a full OCI/SBOM scan; exact vendor CUDA torch wheel not covered by PyPI advisory lookup; no FTO approval |

Tests of earlier 0.33 code and hardware remain historical. Current 0.38.1 has
code and dependency changes. The delivered evidence report separately records
commands, final archive hash, test counts and whether a check was run against
the integrated candidate or its unchanged subsystem.

## Re-run commands in an isolated lab

Use only disposable databases, keys and storage. See individual lab documentation
for environment variables, exact tools and confirmations.

```sh
make smoke
python3 enterprise_acceptance.py
python3 benchmark_sustained.py --rounds 4
# Set disposable PostgreSQL DSN and install exact wheel dependencies first:
python3 -m unittest discover -s tests -v
python3 benchmark_sustained.py --real-pg --confirm-disposable-pg --rounds 4
python3 monitoring_lab.py --tool-dir /path/to/verified/prometheus --confirm-disposable-pg
```

## Gates still requiring independent evidence

- Real current OCI builds, full image SBOM and fresh vulnerability scans; current
  container execution, Kubernetes Pods, CNPG operator, CNI and network-policy
  enforcement; native UDS engine transport. This lab has no container engine
  socket and does not permit Unix-domain socket binding.
- Customer external identity, storage, real workload and independent physical
  fault domains; measured production RTO/RPO, no false production SLA claims.
- Actual NVIDIA hardware and reviewed model workload, 2/4 independent trusted
  model instances, physical 1–128 cards and performance. The software provides
  logical app-level reservations only, not hard VRAM/SM partitions.
- Source rights, third-party runtime/model licenses, formal jurisdiction-
  specific FTO and maintainer publication authorization, security reporting,
  protected branch, signed release provenance and actual hosted CI results.
