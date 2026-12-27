"""Application-level empirical runtime scoring. No invented GPU benchmarks.
Every measurement is worker wall-time, not independent hardware proof.
"""
import json,math,statistics
MIN_SAMPLES=5
MAX_SAMPLES=32
MAX_AGE=7*86400
def key(policy,report):
    # LLM profiles use input token buckets, requested output length and stream mode; actual output variance is captured in empirical samples.
    if (policy.backend not in ("cuda","vllm") or policy.backend=="cuda" and policy.profile!="matmul" or policy.engine_revision=="unversioned" or not report):return None
    return json.dumps([policy.backend,policy.profile,policy.engine_revision,report["model"],report["driver"],report["total_mib"]],ensure_ascii=False,separators=(",",":"))
def estimate(values,rate):
    values=sorted(x for x in values if type(x) in (int,float) and math.isfinite(x) and x>0)
    if len(values)<MIN_SAMPLES:return None
    middle=statistics.median(values);p90=values[math.ceil(.9*len(values))-1]
    return {"n":len(values),"p50_s":middle,"p90_s":p90,"cost_yuan":middle*rate/3600 if rate>0 else None}
def choose(candidates,remaining):
    """Rank known ready candidates. Missing price is not zero; no predicted SLO guarantee."""
    if not candidates:return None,"no_calibrated_candidate"
    feasible={k:v for k,v in candidates.items() if remaining is None or v["p90_s"]<=remaining}
    priced={k:v for k,v in feasible.items() if v["cost_yuan"] is not None}
    if priced:return min(priced,key=lambda k:(priced[k]["cost_yuan"],priced[k]["p90_s"],k)),"cost_within_target"
    if feasible:return min(feasible,key=lambda k:(feasible[k]["p90_s"],k)),"unpriced_fastest"
    return min(candidates,key=lambda k:(candidates[k]["p90_s"],k)),"fastest_target_at_risk"
