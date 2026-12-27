"""Immutable application result objects. Not GPU memory or tensor paging."""
import os,re,json,uuid,hashlib,base64
from pathlib import Path
from urllib.parse import urlsplit
from pgstore import StorageUnavailable
LIMIT=8*1024*1024
KEY=re.compile(r"results/[0-9a-f-]{36}/[0-9a-f]{64}\.json")
def ref_for(job,data):
    if not re.fullmatch(r"[0-9a-f-]{36}",job) or not isinstance(data,bytes) or not 1<=len(data)<=LIMIT:raise ValueError("invalid result object")
    digest=hashlib.sha256(data).hexdigest()
    return {"key":f"results/{job}/{digest}.json","sha256":digest,"bytes":len(data)}
def check(ref,data=None):
    if not isinstance(ref,dict) or not KEY.fullmatch(str(ref.get("key",""))) or not re.fullmatch(r"[0-9a-f]{64}",str(ref.get("sha256",""))) or not ref["key"].endswith(ref["sha256"]+".json") or type(ref.get("bytes")) is not int or not 1<=ref["bytes"]<=LIMIT:raise StorageUnavailable("invalid object reference")
    if data is not None and (len(data)!=ref["bytes"] or hashlib.sha256(data).hexdigest()!=ref["sha256"]):raise StorageUnavailable("object checksum mismatch")
class PosixStore:
    def __init__(self,root,identity="shared-posix"):
        self.root=Path(root).resolve();self.root.mkdir(parents=True,exist_ok=True,mode=0o700)
        self.identity="posix:"+identity
    def _path(self,ref):
        check(ref);p=self.root/ref["key"]
        if not p.resolve().is_relative_to(self.root):raise StorageUnavailable("object path escaped trusted root")
        return p
    def get(self,ref):
        try:
            with open(self._path(ref),"rb") as f:raw=f.read(LIMIT+1)
            check(ref,raw);return raw
        except (OSError,ValueError) as e:raise StorageUnavailable("result storage unavailable") from e
    def put(self,job,raw):
        ref=ref_for(job,raw);p=self._path(ref)
        try:
            p.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
            tmp=p.parent/("."+uuid.uuid4().hex+".tmp")
            try:
                with os.fdopen(os.open(tmp,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),"wb") as f:f.write(raw);f.flush();os.fsync(f.fileno())
                try:os.link(tmp,p)
                except FileExistsError:pass
                # Durability depends on filesystem and its replication policy.
                # Verify existing immutable object rather than overwrite.
                self.get(ref)
                # Sync each directory level for newly created path entries.
                for directory in (p.parent,p.parent.parent,self.root):
                    fd=os.open(directory,os.O_RDONLY)
                    try:os.fsync(fd)
                    finally:os.close(fd)
            finally:
                if tmp.exists():tmp.unlink()
            return ref
        except (OSError,ValueError) as e:raise StorageUnavailable("result storage write unavailable") from e
def validate_s3_origin(endpoint):
    if endpoint is None:return None
    if not isinstance(endpoint,str) or not endpoint or len(endpoint)>2048 or any(ord(c)<33 or ord(c)>126 or c=="\\" for c in endpoint):raise ValueError("invalid S3 endpoint")
    try:
        p=urlsplit(endpoint);_=p.port
        if p.scheme!="https" or not p.hostname or p.username is not None or p.password is not None or p.query or p.fragment or p.path not in ("","/"):raise ValueError("S3 endpoint must be an HTTPS origin without embedded credentials or path")
    except ValueError as e:raise ValueError("trusted HTTPS S3 origin required") from e
    return endpoint.rstrip("/")
class S3Store:
    def __init__(self,bucket,prefix="",endpoint=None,client=None,region=None,logical_identity=None,ca_file=None):
        endpoint=validate_s3_origin(endpoint)
        if not isinstance(bucket,str) or not bucket or not isinstance(prefix,str) or not re.fullmatch(r"[a-zA-Z0-9/_-]*",prefix):raise ValueError("trusted HTTPS S3 configuration required")
        if logical_identity is not None and (not isinstance(logical_identity,str) or not 1<=len(logical_identity)<=256):raise ValueError("invalid logical storage identity")
        if ca_file is not None and (not isinstance(ca_file,str) or not Path(ca_file).is_file()):raise ValueError("trusted S3 CA file required")
        self.bucket=bucket;self.prefix=prefix.strip("/");self.identity="s3:"+logical_identity if logical_identity else "s3:"+str(endpoint)+"/"+bucket+"/"+self.prefix
        if client is None:
            import boto3
            from botocore.config import Config
            # Custom origins use path-style addressing and explicit TLS trust.
            # No implicit HTTP proxy forwarding for signed S3 requests.
            options={"s3":{"addressing_style":"path"}} if endpoint else {}
            client=boto3.session.Session().client("s3",endpoint_url=endpoint,region_name=region,verify=ca_file or True,config=Config(connect_timeout=3,read_timeout=10,retries={"max_attempts":2,"mode":"standard"},proxies={},**options))
        self.c=client
    def object_key(self,ref):
        check(ref);return (self.prefix+"/" if self.prefix else "")+ref["key"]
    def get(self,ref):
        try:
            r=self.c.get_object(Bucket=self.bucket,Key=self.object_key(ref));body=r["Body"]
            try:data=body.read(LIMIT+1)
            finally:body.close()
            check(ref,data);return data
        except Exception as e:raise StorageUnavailable("S3 object unavailable or corrupt") from e
    def put(self,job,raw):
        ref=ref_for(job,raw)
        try:
            self.c.put_object(Bucket=self.bucket,Key=self.object_key(ref),Body=raw,ContentType="application/json",ChecksumSHA256=base64.b64encode(hashlib.sha256(raw).digest()).decode(),IfNoneMatch="*")
        except Exception as e:
            # Ambiguous write or pre-existing object: accept only byte-for-byte confirmed contents.
            try:self.get(ref)
            except StorageUnavailable:raise StorageUnavailable("S3 immutable write unavailable") from e
        self.get(ref);return ref
def from_config(c):
    if not c:return None
    if c["kind"]=="posix":return PosixStore(c["root"],c.get("identity","shared-posix"))
    if c["kind"]=="s3":return S3Store(c["bucket"],c.get("prefix",""),c.get("endpoint"),region=c.get("region"),logical_identity=c.get("identity"),ca_file=c.get("ca_file"))
    raise ValueError("unknown result storage backend")
