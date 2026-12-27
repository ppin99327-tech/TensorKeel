"""Local Python package SBOM (not an OCI image SBOM). No network or package installation."""
import argparse,hashlib,importlib.metadata as md,json,re,sys,time,uuid
from pathlib import Path
def build():
    out=[]
    for d in md.distributions():
        name=d.metadata.get("Name","unnamed");version=d.version
        lic=d.metadata.get("License-Expression") or d.metadata.get("License") or None
        # Only declared short SPDX-like expressions; long/freeform text is unknown, not blessed.
        if lic and (len(lic)>128 or "\n" in lic):lic=None
        files=[]
        for f in d.files or []:
            n=str(f).replace("\\","/")
            if ".dist-info/" not in n or not re.search(r"/(?:LICEN[CS]E|NOTICE|COPYING)(?:[._/-]|$)",n,re.I):continue
            try:
                p=Path(d.locate_file(f))
                if p.is_file() and p.stat().st_size<=1024*1024:files.append({"path":n,"sha256":hashlib.sha256(p.read_bytes()).hexdigest()})
            except OSError:pass
        out.append({"type":"library","name":name,"version":version,"purl":"pkg:pypi/"+re.sub(r"[-_.]+","-",name).lower()+"@"+version,"licenses":[{"license":{"name":lic or "NOASSERTION"}}],"properties":[{"name":"gpu-fabric:license-files","value":json.dumps(files,sort_keys=True)}]})
    return {"bomFormat":"CycloneDX","specVersion":"1.5","serialNumber":"urn:uuid:"+str(uuid.uuid4()),"version":1,"metadata":{"properties":[{"name":"gpu-fabric:scope","value":"python-environment-only"},{"name":"gpu-fabric:notice","value":"Not an image or legal approval."}]},"components":sorted(out,key=lambda x:(x["name"].lower(),x["version"]))}
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--output",required=True);a=p.parse_args()
    with open(a.output,"x") as f:json.dump(build(),f,indent=2)
