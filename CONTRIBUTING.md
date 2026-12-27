# Contributing

TensorKeel welcomes reproducible improvements to trusted application GPU
pooling, operator workflows, documented qualification and open source
maintainability. It is not a general-purpose virtual GPU or hostile-code
sandbox.

## Local developer loop

Use a clean checkout. Python 3.10+ and Node.js are enough for local CPU/UI
tests. Additional pinned dependencies and disposable services are required
for PostgreSQL, S3, image, Kubernetes and hardware integration.

```sh
python3 quickstart.py
make smoke
```

For a focused regression, run the relevant test module via discovery. For
example, `python3 -m unittest discover -s tests -p test_first_run.py -v`.
The reference lab is loopback-only and temporary. If an integration test
is skipped because a dependency/service is absent, report the skip
explicitly; do not describe the integration as passed.

## Before proposing a change

1. Reproduce the defect with a minimally scoped fixture and expected outcome.
2. Keep the change focused; include positive and negative regression tests.
   Security, durable leases, tenant boundaries and recovery need adverse
   scenarios (duplicate/reordered events, partial failures, stale state,
   conflicting identity) as well as normal operation.
3. Read the [maintainer map](docs/maintainer-map.md) before extending a
   protocol, model, driver, store, scheduler or controller. Preserve
   existing invariants and explicitly document compatibility.
4. Run local tests; state precisely which checks used real external services,
   containers or devices, synthetic inventory and mocks. Include versions
   and fixture scope without sharing sensitive values. Do not report
   simulation as GPU performance.
5. If changing API routes, update and regenerate the contract using
   `python3 api_contract.py > openapi.json` and run the contract tests.
   If changing UI labels, preserve English, Japanese, Spanish and Simplified
   Chinese, and run `node ui/test_ui.js`.
6. If introducing dependencies, review license/distribution rights and
   transitive dependency resolution; update the matching locked inventory
   and associated release evidence. Do not weaken scanner thresholds to
   obtain a green result.
7. Add changelog and relevant documentation entries for behavior,
   compatibility, dependencies and limitations. Follow the [release
   checklist](docs/first-public-release.md) rather than committing lab
   artifacts or credentials.

### Pull request checklist

- [ ] Reproduction and expected behavior
- [ ] Regression tests and exact command/results (including any skips)
- [ ] Tenant/worker identity, rollback and failure implications reviewed
- [ ] API, localization and compatibility documentation updated if affected
- [ ] Dependency/third-party rights and security implications identified
- [ ] No personal/customer data, tokens, DSNs, model weights, driver binaries
  or private evidence

Use disposable isolated PostgreSQL, Kind and destructive recovery labs.
Do not point acceptance scripts at an existing production cluster or reuse
customer credentials. For hardware, specify actual driver/runtime/SKU,
number of physical cards, workload and exact achieved behavior. An
allocator quota is not hardware isolation.

## Security and licensing

Report potential vulnerabilities through the approved private security
channel in SECURITY.md, not a public issue containing exploitable detail.
Contributions must be yours to license under Apache-2.0. Do not copy
proprietary code or materials, bypass license requirements, or introduce
unreviewed dependencies. Original source licensing is not third-party,
runtime/model distribution or patent clearance. Public contribution and
security channels depend on maintainer activation.
