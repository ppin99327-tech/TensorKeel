"""Strict image entrypoint: fixed GPU backend, private TLS, reviewed model source."""
import json
import os
from pathlib import Path
import re
import sys
from urllib.parse import urlsplit

from gpu_runtime_check import gpu_probe

ROOT=Path(__file__).resolve().parent


def command(spec, argv, python=sys.executable, root=ROOT):
    profile=spec.get("profile")
    if profile not in ("cuda","vllm"):
        raise ValueError("unknown GPU image profile")
    target=root/("worker.py" if profile=="cuda" else "supervise_vllm.py")
    args=list(argv)
    if args in (["-h"],["--help"]):
        return [python,str(target),*args]
    common={"--hub","--token-env","--ca-file"}
    allowed=common|({"--backend","--client-cert","--client-key","--slice-layout"} if profile=="cuda" else {"--model","--tokenizer-path","--kv-bytes","--max-context","--model-manifest","--expected-manifest-sha256","--slice-layout","--slice-idle-seconds","--model-profile-config"})
    parsed={};i=0
    while i<len(args):
        flag,sep,val=args[i].partition("=")
        if flag not in allowed or flag in parsed:
            raise ValueError("unsupported, abbreviated or duplicate GPU Worker option")
        if not sep:
            i+=1
            if i>=len(args):raise ValueError("missing GPU Worker option value")
            val=args[i]
        if not val or val.startswith("-"):
            raise ValueError("invalid GPU Worker option value")
        parsed[flag]=val;i+=1
    hub=urlsplit(parsed.get("--hub",""))
    if hub.scheme!="https" or not hub.hostname or hub.username or hub.password or hub.query or hub.fragment or hub.path not in ("","/"):
        raise ValueError("GPU image requires private HTTPS Hub origin")
    if bool(parsed.get("--client-cert"))!=bool(parsed.get("--client-key")):
        raise ValueError("client certificate and key must be paired")
    if profile=="cuda":
        if parsed.get("--backend","cuda")!="cuda":
            raise ValueError("CUDA image cannot select another backend")
        parsed["--backend"]="cuda"
        if "--slice-layout" in parsed and not Path(parsed["--slice-layout"]).is_absolute():
            raise ValueError("slice layout must be a reviewed absolute local path")
    else:
        if "--model-profile-config" in parsed:
            if "--token-env" not in parsed or "--slice-layout" not in parsed or any(k in parsed for k in ("--model","--tokenizer-path","--kv-bytes","--max-context","--model-manifest","--expected-manifest-sha256")):
                raise ValueError("heterogeneous model slices require only reviewed profile config and layout")
            if not all(Path(parsed[k]).is_absolute() for k in ("--model-profile-config","--slice-layout")):raise ValueError("reviewed local absolute profile config and layout required")
            target=root/"worker.py";parsed["--backend"]="vllm"
        else:
            for flag in ("--token-env","--model","--tokenizer-path","--kv-bytes","--model-manifest","--expected-manifest-sha256"):
                if flag not in parsed:raise ValueError("reviewed local model and token/KV configuration required")
            if not re.fullmatch(r"[0-9a-f]{64}",parsed["--expected-manifest-sha256"]):
                raise ValueError("approved model manifest SHA256 required")
            model=Path(parsed["--model"]);tokenizer=Path(parsed["--tokenizer-path"])
            if not model.is_absolute() or not tokenizer.is_absolute() or not tokenizer.resolve().is_relative_to(model.resolve()):
                raise ValueError("tokenizer must be part of the reviewed model artifact tree")
            if "--slice-layout" in parsed:
                if not Path(parsed["--slice-layout"]).is_absolute():raise ValueError("slice layout requires reviewed absolute path")
                target=root/"worker.py";parsed["--backend"]="vllm"
            elif "--slice-idle-seconds" in parsed:raise ValueError("idle reclamation requires slice layout")
    return [python,str(target),*[x for k,v in parsed.items() for x in (k,v)]]


def main():
    spec=json.loads((ROOT/"expected-runtime.json").read_text())
    args=sys.argv[1:]
    cmd=command(spec,args)
    if args not in (["-h"],["--help"]):
        # Run a tiny reference calculation before starting the service. exec
        # replaces this process, hence no extra persistent CUDA context.
        print(json.dumps(gpu_probe(spec)),flush=True)
    os.execv(cmd[0],cmd)


if __name__=="__main__":
    main()
