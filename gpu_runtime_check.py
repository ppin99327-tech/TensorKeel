"""Check a candidate image's declared platform/runtime or an approved GPU.
A CPU image build import check is explicitly not a GPU acceptance result.
"""
import argparse
import importlib.metadata as md
import json
import platform
import re
import sys
from pathlib import Path


def validate(spec, get_version=md.version, python=None, machine=None, libc=None, torch=None):
    if set(spec) != {"profile", "python", "machine", "libc", "torch", "cuda", "packages"}:
        raise ValueError("unexpected runtime specification fields")
    if spec["profile"] not in {"cuda", "vllm"} or spec["machine"] != "x86_64" or spec["libc"] != "glibc":
        raise ValueError("only reviewed Linux amd64 glibc runtime supported")
    current_python = python or f"{sys.version_info.major}.{sys.version_info.minor}"
    if current_python != spec["python"] or (machine or platform.machine()) != spec["machine"] or (libc or platform.libc_ver()[0]) != spec["libc"]:
        raise RuntimeError("runtime platform/ABI mismatch")
    packages = spec["packages"]
    if not isinstance(packages, dict) or not packages or packages.get("torch") != spec["torch"]:
        raise ValueError("runtime package contract missing torch")
    if spec["profile"] == "vllm" and not {"vllm", "transformers"} <= packages.keys():
        raise ValueError("vLLM package contract incomplete")
    if torch is None:
        import torch
    for name, expected in packages.items():
        if not isinstance(expected, str) or not expected or get_version(name) != expected:
            raise RuntimeError("runtime package version mismatch: " + name)
    if str(torch.__version__) != spec["torch"] or torch.version.cuda != spec["cuda"]:
        raise RuntimeError("PyTorch or compiled CUDA runtime mismatch")
    return {"scope": "PLATFORM_AND_IMPORT_CHECK_ONLY", "profile": spec["profile"],
            "python": current_python, "torch": str(torch.__version__), "cuda": torch.version.cuda,
            "packages_verified": len(packages), "gpu_validated": False}


def gpu_probe(spec):
    from telemetry import discover
    import torch
    out = validate(spec, torch=torch)
    physical = discover()
    if not torch.cuda.is_available() or torch.cuda.device_count() != 1:
        raise RuntimeError("one actual CUDA device required; CPU fallback forbidden")
    a = torch.tensor([[1.0, 2.0], [3.0, 4.0]], device="cuda:0")
    y = a @ a
    torch.cuda.synchronize(0)
    if not y.is_cuda or y.cpu().tolist() != [[7.,10.],[15.,22.]]:
        raise RuntimeError("CUDA reference result mismatch")
    out.update(scope="SINGLE_VISIBLE_CUDA_REFERENCE_PROBE", gpu_validated=True,
               model=physical["model"], driver=physical["driver"], total_mib=physical["total_mib"],
               mig=physical["mig"], compute_capability=list(torch.cuda.get_device_capability(0)))
    return out


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--spec",required=True)
    p.add_argument("--gpu",action="store_true")
    p.add_argument("--confirm-exclusive-gpu-lab",action="store_true")
    args=p.parse_args()
    if args.gpu and not args.confirm_exclusive_gpu_lab:
        p.error("explicit exclusive GPU lab approval required")
    spec=json.loads(Path(args.spec).read_text())
    print(json.dumps(gpu_probe(spec) if args.gpu else validate(spec),indent=2))


if __name__=="__main__":
    main()
