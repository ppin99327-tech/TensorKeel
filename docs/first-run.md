# First run: actual CPU job API

No GPU, Docker, cloud account, model download, or pip installation is required.
Use Python 3.10+ on a POSIX terminal (Linux/macOS; the tested environment is
Linux). This is a local development lab, not a production deployment.

## 1. Verify the CPU reference path

From your checked-out source folder:

```sh
python3 quickstart.py
```

The expected JSON reports `CPU_REFERENCE_ONLY`, result
`[[19,22],[43,50]]`, two started CPU Workers and successful idempotency. It
starts real local processes and shuts them down automatically. The
`first_verified_receipt_seconds` field measures startup through verified
job receipt and duplicate-key submission, excluding shutdown. This is a
local measurement, not a timing SLA.

## 2. Keep a local playground running

```sh
python3 quickstart.py --serve
```

After an actual initial CPU job succeeds, the terminal prints a single JSON
line containing a loopback URL and **two temporary tokens** (tenant and
admin). Do not copy tokens to issue reports or share them. Open the printed
URL in a browser and paste the admin token only into the dashboard. This shows
real CPU worker/task status, not simulated GPU utilization. Open **Getting
started & deployment checks** in the overview to see the connection and
operator prerequisite states. The four-step guide links to existing node
enrollment and model-center operations; it never invokes commands or installs
anything. Disabled or unconfirmed services are not counted as ready. English
is the first-visit language; explicit EN/ZH/JA/ES preferences remain saved in
the browser. No token is persisted by the dashboard.

In a second terminal, from the source folder run:

```sh
python3 examples/cpu_client.py --url http://127.0.0.1:PORT
```

Replace the URL with the printed one; paste the **tenant token** at the
no-echo prompt. The client submits a real CPU matrix job, sends the same
idempotency key again, polls the job receipt, and verifies the expected
result. It refuses external endpoints, redirects, and proxy use. A process
can alternatively provide an ephemeral `GF_DEMO_TENANT_TOKEN` environment
variable. Do not put a real credential on a command line.

Stop the first terminal with Ctrl+C. The Hub, Worker processes, temporary
ledger and tokens are discarded. A new launch generates new tokens. No
network listener outside loopback is opened.

## 3. Inspect the operations console (synthetic devices, not a GPU test)

```sh
python3 demo_console.py --port 0
# or see independent logical model slice states:
python3 demo_console.py --port 0 --model-slices
```

Open the actual URL printed by the process, paste its temporary demo token.
These modes display 128 synthetic devices or one synthetic parent with two
model profiles; they do not execute GPU jobs or load models. Stop with Ctrl+C.

## 4. See the code and limitations

- [REST API / OpenAPI](api.md), [deployment options](deploy.md),
  [software slicing](software-slices.md), [model slice design](heterogeneous-model-slices.md).
- [Current verification scope](non-gpu-release-qualification.md),
  [physical GPU qualification](hardware-acceptance.md), [release readiness](readiness.md).
- Run `make smoke` to check the full local source suite (Node.js is needed
  for the JavaScript UI checks). PostgreSQL integration tests require an
  explicitly configured disposable service and the locked dependencies.

## Troubleshooting

- No token or URL: wait for the CPU job or synthetic inventory to initialize.
  If the process exits, copy the error and OS/Python version; remove tokens.
- Address already in use: `--port 0` selects a free port for the demo.
  The CPU lab retries no remote host and starts only on a local free port.
- Slow or failed CPU startup: run `python3 quickstart.py` first; check that
  Python can open loopback connections and write to a temporary directory.
  A missing readiness or Worker job deadline is reported with the relevant
  local prerequisite; do not share ephemeral tokens or raw credentials.
- Cannot see NVIDIA devices: that is expected in this CPU/synthetic demo.
  Do not infer GPU support from it. Actual GPU integration has separate
  driver, model, and runtime requirements.

## Choose the right next step

| I want to… | Command or guide | What it actually verifies |
|---|---|---|
| Run my first job | `python3 quickstart.py` | Real loopback CPU job, two Workers, receipt and idempotency |
| Explore the actual local API | `python3 quickstart.py --serve` | Same disposable CPU path; actual UI and jobs |
| Inspect a 128-device fleet | `python3 demo_console.py --port 0` | Synthetic inventory/UI only; no GPU capacity claim |
| Test an offline binary switch | `python3 quickstart.py --rollout` | Stopped process restart and prior receipts in the disposable CPU ledger; not a database migration |
| Evaluate connected CPU infrastructure | [PG-only runtime and deployment](deploy.md) | Exact CPU image, private PostgreSQL, Kubernetes and reviewed deployment |
| Qualify your real NVIDIA workload | [hardware acceptance](hardware-acceptance.md) | Physical SKU, driver, model, workload and failure acceptance |

Useful exit criteria: the non-interactive command must exit zero, report
the exact matrix result, two Workers and idempotency success; anything
else is a failed evaluation. Do not interpret synthetic inventory,
allocator estimates, CPU tasks or a rendered manifest as real GPU
performance. The offline lab neither installs packages nor modifies a
cluster; it does not require you to submit source code to a third party.

For the repository structure and extension boundaries, see
[maintainer map](maintainer-map.md).
