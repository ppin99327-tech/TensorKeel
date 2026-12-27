"""Generate bounded rdma-core rping commands for a private two-host acceptance lab.
No server or remote connection is started by this tool. Run commands manually
only on operator-authorized isolated hosts with approved rdma-core installed.
This is host memory diagnostic, not application/GPU data-path support.
"""
import argparse
import ipaddress
import json
import shlex

PRIVATE=(ipaddress.ip_network("10.0.0.0/8"),ipaddress.ip_network("172.16.0.0/12"),ipaddress.ip_network("192.168.0.0/16"))
def private_address(s):
    a=ipaddress.IPv4Address(s)
    if not any(a in n for n in PRIVATE):raise ValueError("explicit RFC1918 lab addresses required")
    return str(a)

def commands(server,client,port=18515,count=64,size=256):
    server,client=private_address(server),private_address(client)
    if server==client:raise ValueError("two distinct private lab addresses required")
    if not all(type(x) is int for x in (port,count,size)) or not 1024<=port<=65535 or not 1<=count<=256 or not 64<=size<=1024:
        raise ValueError("bounded nonprivileged port, message count and size required")
    # The explicit source address selects a route; verify actual HCA on each
    # host independently. No automatic claim from command exit or local link.
    common=["-p",str(port),"-C",str(count),"-S",str(size),"-V","-v"]
    srv=["timeout","45s","rping","-s","-a",server,*common]
    cli=["timeout","45s","rping","-c","-I",client,"-a",server,*common]
    return {"scope":"OPERATOR_ONLY_HOST_BUFFER_RDMA_TEST_COMMANDS_NOT_RUN",
            "server_command":shlex.join(srv),"client_command":shlex.join(cli),
            "count":count,"size_bytes":size,"actual_rdma_verified":False,"gpu_rdma_verified":False,
            "notes":["Only on a firewall-isolated, approved two-host lab. Start server first; no persistent listener. Both sides must complete and client validates every host buffer. Confirm actual hardware/route and device counters independently.",
                     "No GPUDirect, NCCL, distributed GPU launch, throughput or production SLA claim. No silent TCP fallback and no external downloads."]}

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server",required=True);p.add_argument("--client",required=True)
    p.add_argument("--port",type=int,default=18515);p.add_argument("--count",type=int,default=64);p.add_argument("--size",type=int,default=256)
    a=p.parse_args()
    try:print(json.dumps(commands(a.server,a.client,a.port,a.count,a.size),indent=2))
    except ValueError as e:p.error(str(e))
if __name__=="__main__":main()
