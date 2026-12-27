"""Read-only engine KV telemetry adapter, not KV tensors, swapping or cached prompts."""
import math
import re

from broker import BrokerError

MAP={
 "vllm:kv_cache_usage_perc":"used_fraction",
 "vllm:gpu_cache_usage_perc":"used_fraction",
 "vllm:num_requests_running":"running",
 "vllm:num_requests_waiting":"waiting",
 "vllm:prefix_cache_hits":"prefix_hits",
 "vllm:prefix_cache_hits_total":"prefix_hits",
 "vllm:prefix_cache_queries":"prefix_queries",
 "vllm:prefix_cache_queries_total":"prefix_queries",
 "vllm:external_prefix_cache_hits":"external_hits",
 "vllm:external_prefix_cache_hits_total":"external_hits",
 "vllm:external_prefix_cache_queries":"external_queries",
 "vllm:external_prefix_cache_queries_total":"external_queries",
}
# Only untimestamped samples, collected directly from the trusted private
# engine, are accepted. An explicit exporter timestamp could be stale despite
# a successful HTTP scrape; do not treat receipt time as observation time.
LINE=re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{[^\n]*\})?\s+([-+0-9.eE]+)$')
NAME=re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?=\{|\s|$)')
MAX_BYTES=1024*1024
MAX_COUNT=10**15


def _value(k,v):
    limit=1 if k=="used_fraction" else MAX_COUNT
    # Check the range before math.isfinite or converting to float: a huge
    # JSON integer must be an invalid sample, not an OverflowError in Hub.
    if type(v) not in (int,float) or not 0<=v<=limit:
        raise BrokerError("invalid cache metric")
    if not math.isfinite(v) or (k!="used_fraction" and int(v)!=v):
        raise BrokerError("invalid cache metric")
    return float(v)


def validate_kv(raw):
    if not isinstance(raw,dict):raise BrokerError("KV telemetry required")
    out={k:_value(k,raw[k]) for k in set(MAP.values()) if k in raw}
    if "used_fraction" not in out:raise BrokerError("KV occupancy absent")
    return out


def parse_metrics(text):
    if not isinstance(text,str) or len(text)>MAX_BYTES or len(text.encode())>MAX_BYTES:
        raise ValueError("bounded metric scrape")
    values={}
    for line in text.splitlines():
        line=line.strip()
        name=NAME.match(line)
        if not name or name[1] not in MAP:continue
        m=LINE.fullmatch(line)
        # Never discard malformed samples of a recognized metric: they can
        # represent an unobservable hot rank. Unknown metric families are
        # ignored, as are HELP/TYPE comments.
        if not m:raise BrokerError("malformed or timestamped cache metric")
        k=MAP[m[1]]
        try:v=_value(k,float(m[2]))
        except (ValueError,OverflowError) as exc:raise BrokerError("invalid cache metric") from exc
        values[k]=max(values.get(k,0),v)
    # Conservative maximum across ranks AND occupancy aliases. Taking only
    # the newer alias could ignore a higher legacy sample in a mixed export.
    return validate_kv(values)
