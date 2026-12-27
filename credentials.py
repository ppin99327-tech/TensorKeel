"""Optional atomically replaced local token file; digest-only in-memory cache.

Exact configured credential names, no new roles. Invalid/unreadable snapshot
fails closed: no fallback to a previous token or environment variables.
"""
import hashlib,hmac,json,os,stat,threading
from pathlib import Path
MAX_BYTES=1024*1024
def digests(bindings,values):
    if set(values)!=set(bindings):raise ValueError("credential set mismatch")
    result={}
    for name,principal in bindings.items():
        token=values[name]
        if not isinstance(token,str) or not 16<=len(token)<=1024 or not token.isascii() or any(ord(c)<33 or ord(c)>126 for c in token):raise ValueError("invalid credential")
        d=hashlib.sha256(token.encode()).digest()
        if d in result:raise ValueError("duplicate token")
        result[d]=principal
    return result
def reject_duplicates(items):
    obj={}
    for k,v in items:
        if k in obj:raise ValueError("duplicate credential field")
        obj[k]=v
    return obj
def file_signature(s):
    return (s.st_dev,s.st_ino,s.st_mtime_ns,s.st_ctime_ns,s.st_size)
class TokenFile:
    def __init__(self,path,bindings):
        self.path=Path(path);self.bindings=dict(bindings);self.lock=threading.Lock();self.signature=None;self.keys={}
        if not self.snapshot():raise ValueError("credential file invalid or unreadable")
    def snapshot(self):
        with self.lock:
            try:
                fd=os.open(self.path,os.O_RDONLY|os.O_NONBLOCK)
                with os.fdopen(fd,"rb") as f:
                    s=os.fstat(f.fileno())
                    if not stat.S_ISREG(s.st_mode) or not 1<=s.st_size<=MAX_BYTES or s.st_uid not in (0,os.geteuid()) or s.st_mode&0o027:raise ValueError("unsafe credential file")
                    signature=file_signature(s)
                    if signature!=self.signature:
                        raw=f.read(MAX_BYTES+1)
                        if len(raw)!=s.st_size or file_signature(os.fstat(f.fileno()))!=signature:
                            raise ValueError("credential file changed during read")
                        data=json.loads(raw.decode("utf-8"),object_pairs_hook=reject_duplicates)
                        if not isinstance(data,dict):raise ValueError("credential object required")
                        self.keys=digests(self.bindings,data);self.signature=signature
                return dict(self.keys)
            except (OSError,ValueError,TypeError,UnicodeError,RecursionError):
                self.keys={};self.signature=None;return {}
    def get(self,digest):
        return next((r for k,r in self.snapshot().items() if hmac.compare_digest(k,digest)),None)
    def ready(self):return bool(self.snapshot())
