"""Fail-closed apt simulation guard for exact Torch image repair."""
import argparse,re,subprocess
PURGE={"python3-pip","python3-setuptools","python3-wheel","linux-libc-dev"}
# Only specific compile-time header packages observed in the upstream runtime.
# The actual simulation may remove a subset, never runtime libc/Python/CUDA/RDMA.
OPTIONAL_DEV={"libc6-dev","libc-dev-bin","libcrypt-dev","libexpat1-dev",
              "libpython3-dev","libpython3.12-dev","python3-dev","python3.12-dev",
              "zlib1g-dev","libjpeg-dev","libjpeg-turbo8-dev","libjpeg8-dev","libpng-dev"}
ALLOWED=PURGE|OPTIONAL_DEV
def require(ok,msg):
    if not ok:raise ValueError(msg)
def simulated_removals(raw):
    require(type(raw) is str and 0<len(raw)<=1024*1024,"bounded apt simulation required")
    removed=set()
    for line in raw.splitlines():
        line=line.strip()
        # LC_ALL=C yields stable apt simulation operations; any installation or
        # configuration in this removal transaction is unexpected and blocked.
        if line.startswith(("Inst ","Conf ")):raise ValueError("purge simulation installs/configures another package")
        if line.startswith(("Remv ","Purg ")):
            m=re.match(r"^(?:Remv|Purg) ([a-z0-9][a-z0-9+.-]*(?::[a-z0-9_-]+)?)(?:\s|$)",line)
            require(m is not None,"unrecognized apt removal operation")
            name=m.group(1).split(":",1)[0]
            require(name in ALLOWED and name not in removed,"purge simulation removes an unapproved or duplicate package")
            removed.add(name)
    require(PURGE<=removed<=ALLOWED,"purge simulation must remove only reviewed packages and all required targets")
    return removed
def installed(raw):
    out={}
    for line in raw.splitlines():
        fields=line.split("\t")
        require(len(fields)==3,"invalid dpkg inventory")
        status,n,v=fields
        if len(status)==3 and status[1]=="i" and status[2]==" ":
            require(n not in out and n and v,"duplicate dpkg identity")
            out[n]=v
    return out
def main():
    p=argparse.ArgumentParser();p.add_argument("mode",choices=("simulation","post-purge"));p.add_argument("file",nargs="?");a=p.parse_args()
    if a.mode=="simulation":
        require(a.file is not None,"simulation file required")
        with open(a.file,encoding="utf-8") as f:simulated_removals(f.read(1024*1024+1))
    else:
        raw=subprocess.check_output(["dpkg-query","-W","-f=${db:Status-Abbrev}\t${Package}\t${Version}\n"],text=True,timeout=30)
        require(not PURGE & installed(raw).keys(),"distribution duplicates remain installed")
if __name__=="__main__":main()
