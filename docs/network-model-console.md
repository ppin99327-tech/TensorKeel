# 0.39.0 network + model installation console

This is a source technology preview. Existing Hub/Worker transport remains
HTTPS/IP. The fabric module detects and advises; it does not initiate a
distributed CUDA job, claim a multi-GPU lease, or move tensors through RDMA.
A local active port and topology candidate are not end-to-end hardware proof.

## Enable optional management on a trusted administrative Hub

The default gateway exposes no filesystem model-management capability.
On a dedicated operator-controlled Hub, configure approved local storage and
independent node observations with explicitly trusted ownership and permissions:

```sh
python3 gateway.py --config cluster.example.json --db ./local-ledger.db \
  --model-staging-root /srv/gf-model-staging \
  --model-store-root /srv/gf-model-store \
  --fabric-inventory /srv/gf-fabric/inventory.json
```

This example assumes existing private credentials, existing staging and store
directories and operator-reviewed inventory. For a remote bind use TLS;
model staging is disabled in commercial mode, and must not be enabled on
every replicated Hub. Use a single dedicated admin endpoint and local
operator-owned POSIX storage. Existing model files should be mounted read-only
on actual workers, with a separate coordinated reviewed config rollout.

The **Network & RDMA** view reads operator inventory and joins it to fresh
authorized, idle, unsliced physical slots. It supports TCP, InfiniBand and
RoCE v2 advisory topology plans with matching profile and trust domain;
RDMA must match a reviewed fabric and optionally NUMA. An expired, missing or
invalid report blocks the plan. The CLI additionally supports Kubernetes
NodeList/extended-resource advisory generation. No plan executes or reserves
a workload. See [RDMA design, CLI and real lab procedure](rdma-fabric-planning.md).

The **Model installation center** is admin-only. A guided download command
generator validates the repository ID and exact commit; it never downloads
or executes it. A curator stages the reviewed artifacts using the
[model CLI preparation instructions](model-install.md).
The model catalog, plan, confirm, verify and deployment-fragment actions use
the same backend as the CLI. Heavy file operations run in one bounded
background task; requests and outcomes are recorded in the normal
operational audit ledger (no raw file data or credentials). Do not mount
untrusted staging storage or use this service for tenant uploads.
Only reviewed local files are imported; no model execution, arbitrary
scripts, live policy edits, or commercial authorization. A crash may leave
a private temporary staging directory; the catalog remains authoritative,
and an operator must reconcile before cleanup. Job status is process-local,
publication is immutable and atomic; this is not a distributed install queue.

## Reproduce the checks

```sh
make smoke
python3 -m unittest discover -s tests -p 'test_rdma*.py' -v
python3 -m unittest discover -s tests -p 'test_model_install.py' -v
python3 -m unittest discover -s tests -p 'test_fabric_model_console.py' -v
python3 ui/browser_smoke.py
python3 ui/network_model_smoke.py
```

The browser test operates the actual authenticated API and installs a tiny
synthetic artifact on a local filesystem. GPU/port readings in the fixture
are explicitly labeled synthetic; no real model weights or CUDA execution,
no real RDMA transfer, no actual multi-host GPU run. Historical 0.38.3
hosted CI and OCI evidence cannot be reused as current-build measurements.
