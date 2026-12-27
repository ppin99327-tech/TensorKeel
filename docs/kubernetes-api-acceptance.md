# Kubernetes API and browser acceptance (0.22)

The lab uses actual official checksum-verified Kubernetes API servers
v1.34.0 (historical compatibility only) and v1.36.8 (supported at the test date),
etcd 3.5.26, Helm 3.19.0. It binds temporary components to loopback, creates
new TLS credentials and a private kubeconfig, and never uses an existing
cluster's credentials. No kubelet, scheduler, container runtime, CNPG
operator, physical GPU or Pods were run.

For **both** API versions:
- real Helm lint and template, negative namespace mismatch;
- seven CPU fixture resources accepted by strict server dry-run;
- Helm install, upgrade, rollback to the prior image reference and uninstall
  against actual persistent Kubernetes API objects (three release revisions);
- CNPG v1.28.0 official Cluster CRD installed and established, then all 134
  simulation resources, including 128 Worker Deployment specifications and
  three-instance synchronous CNPG Cluster, accepted by strict server dry-run;
- no simulation Deployments persisted.

A successful server dry-run validates resource schema/admission only. It does
not prove scheduler placement, GPU plugin/device availability, image pulls,
Pod startup, CNI, storage class, secret distribution, operator reconciliation
or actual failover. The fixture images were never pulled. The API lab is
intentionally not a replacement for the existing CI Kind workload test.

## Repeat
Install the reviewed official binaries and PyYAML test dependency:
```sh
python3 -m pip install -r requirements-kube-api-test.txt
python3 kube_api_lab.py --helm /path/helm --kubectl /path/kubectl \
  --apiserver /path/kube-apiserver --etcd /path/etcd \
  --cnpg /path/cnpg-1.28.0.yaml --confirm-local-disposable
```
Use the official version matching your intended operator, and an existing
isolated infrastructure CI cluster for real Pods. See
[kubernetes releases](https://kubernetes.io/releases/),
[Helm binary installation](https://helm.sh/docs/intro/install/),
[CNPG v1.28 manifest](https://github.com/cloudnative-pg/cloudnative-pg/blob/main/releases/cnpg-1.28.0.yaml).

## Real browser
Debian Chromium headless shell 156.0.8078.129, with Playwright, ran 72 view
checks (four locales × desktop/mobile × nine pages) on the local synthetic
128-device dashboard. Confirmed no page errors, no page-wide horizontal
overflow, correct locale and 128 device rows, invalid-token clearing. The
actual browser exposed the stale v0.14 label; the served HTML now gets the
version from OpenAPI, and the regression verifies it. Locator-based assertions
preserve the existing Content Security Policy rather than allowing unsafe eval.
The historical overview screenshots are retained separately. The data is
simulated and the masked ephemeral demo credential no longer works.

## Independent release archive
`verify_release.py` checks exact archive manifest coverage, duplicates, unsafe
paths, and SHA-256; extracts only the verified trusted local ZIP on explicit
opt-in, statically checks all Docker COPY references/local imports, compares
OpenAPI contract, runs independent CPU HTTP Hub/Worker subprocesses, and
four-language Node UI checks. Static COPY validation is not an OCI image build.

Real GPU workload, actual Kubernetes Pods/CNPG automated failover,
real S3/NFS/vLLM, image build and complete license/FTO remain open.
