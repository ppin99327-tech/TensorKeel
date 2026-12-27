# First real GPU qualification: one dedicated physical NVIDIA card

Status: Kubernetes pilot remains an operator-ready procedure; the distinct [single-VM real A100 application PoC](a100-single-card.md) passed 11/11. No GPU-enabled Kubernetes Pod has been qualified yet. Use a licensed, isolated, explicitly authorized NVIDIA L4 or other approved data-center SKU. No MPS, MIG, NVIDIA time-slicing, HAMi, driver interception or transparent vGPU. No deployment or rental is authorized by this document.

Use the [strict Kubernetes GPU evidence gate](kube-gpu-gate.md) when the lab meets its static device plugin configuration; it verifies Pod/node/image/identity and per-Worker completion observations.

## 1. Environment evidence
Record actual node/Pod identity and Kubernetes version, one whole-card resource request and limit, independently collected UUID/model/memory, driver, CUDA runtime and exact image manifest digest; check installed device plugin is not configured with time-slicing, MPS or MIG. Do not place two arbitrary CUDA Pods on the card. The trusted Worker owns it and tenants only submit supported calls.

Copy the source of single_gpu_pilot.py plus its required modules into the approved test image or mount them read-only through the site's existing workflow. Use a dedicated idle qualification Pod with exactly one whole GPU and no competing requests. The probe imports the real existing TorchBackend, validates the physical device through nvidia-smi, performs a second direct CUDA tensor multiply, explicitly checks CUDA tensor device, synchronizes, and compares to a deterministic CPU reference within 1e-5 absolute tolerance. This will fail on CPU only or multi-GPU visibility.
```sh
python3 single_gpu_pilot.py probe --image 'approved-registry/worker@sha256:<actual-digest>' --confirm-exclusive-lab
```
Save actual output. The digest is operator-supplied, not verified by the probe; independently compare it to the running Pod's container imageID. Record measured driver, torch and CUDA version. Do not run the probe concurrently with an active service on the same physical GPU.

## 2. Service and two tenants
Deploy one approved Worker in an isolated test namespace with the generated configuration. Use a fresh isolated ledger, two tenants with separate credentials, matmul allowed, no shared result access, daily normalized-unit quota A=1 and B>=2. The following verifies (a) one CUDA Worker matches independent physical inventory; (b) same idempotency key across two tenants makes different jobs; (c) duplicate same-tenant requests return the original job; (d) cross-tenant reads return 404; (e) A quota denial doesn't block B; (f) three exact reference results and per-worker completion deltas. Use named environment variable credentials without printing their values.
```sh
python3 single_gpu_pilot.py tenant-pilot --hub 'https://approved-test-hub' --inventory lab-hosts.json --ca approved-lab-ca.pem --confirm-exclusive-lab
```
Required credential envs: GF_ACCEPT_ADMIN, GF_ACCEPT_TENANT_A, GF_ACCEPT_TENANT_B. Keep the saved actual job IDs and idempotency keys private. Stop on unresolved requests and inspect rather than replay blindly. These are application-level quotas and authorization, not GPU memory isolation.

## 3. Worker recovery / bounded interrupted work
Under operator approval only, in the same disposable namespace, choose a fresh separate tenant/quota for recovery and submit an explicitly pure, supported reference workload; record submitted ID and idempotency key. Observe active lease via audited service/operator telemetry; use a controlled Worker Pod termination (do not pull hardware or change production). Wait for peer offline/fenced; verify stale completion cannot replace a committed receipt and no duplicate logical result. If the job completed before the stop, classify as between-jobs recovery and repeat with a suitably bounded operator-selected reference workload rather than misrepresenting an in-flight fault. Verify the Worker registers with the same authorized physical UUID after restart, fresh telemetry and new session; a fresh workload succeeds. Use the existing lease, retry and idempotency controls, explicitly inspect any unknown job and do not auto-replay ambiguous inference. Record fault time, ready/first successful new task time, before/after completion and affected job states. Compare with the documented outage criteria in hardware-acceptance.md. Do not claim physical independent-host failover from one GPU Pod.

## 4. Result boundary
A passing pilot establishes one actual device/runtime/application-level two-tenant flow and observed recovery scenario, not 128 physical GPU scale or data-center failure domains, LLM performance, legal clearance, or hard GPU/VRAM isolation. Reserve separately measured 2/8/16/32/64/128-card tests and licensed inference/container/model tests only after this pilot. The four automated pilot-logic tests in this release check failure/authorization semantics offline, including actual loopback HTTP, CPU results and separate quotas with a deliberately mocked hardware precondition. They do not establish a GPU test result.
