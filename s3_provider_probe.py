"""Write-only synthetic compatibility probe for an explicitly disposable S3 prefix.

No automatic object deletion. Never target existing application keys.
"""
import argparse,base64,concurrent.futures,hashlib,json,uuid
from storage import S3Store

def probe(store):
    from botocore.exceptions import ClientError
    key=(store.prefix+"/" if store.prefix else "")+"_gpu_fabric_provider_probe/"+uuid.uuid4().hex
    def writer(i):
        raw=f"synthetic-conditional-write-{i}".encode()
        try:
            store.c.put_object(Bucket=store.bucket,Key=key,Body=raw,IfNoneMatch="*",ChecksumSHA256=base64.b64encode(hashlib.sha256(raw).digest()).decode())
            return (i,True)
        except ClientError as e:
            if e.response.get("ResponseMetadata",{}).get("HTTPStatusCode") not in (409,412):raise
            return (i,False)
    with concurrent.futures.ThreadPoolExecutor(8) as ex:r=list(ex.map(writer,range(8)))
    winners=[i for i,ok in r if ok]
    if len(winners)!=1:raise RuntimeError("provider failed atomic conditional create probe")
    body=store.c.get_object(Bucket=store.bucket,Key=key)["Body"]
    try:raw=body.read(1024)
    finally:body.close()
    if raw!=f"synthetic-conditional-write-{winners[0]}".encode():raise RuntimeError("provider returned wrong winning object")
    return {"scope":"eight concurrent requests to one configured S3 endpoint; not a multi-endpoint distributed consistency guarantee","conditional_writes":8,"winners":1,"conflicts":7,"winner_content_verified":True,"probe_object_left_in_disposable_prefix":True}
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--bucket",required=True);p.add_argument("--prefix",required=True);p.add_argument("--endpoint",required=True);p.add_argument("--ca-file");p.add_argument("--region",default="us-east-1");p.add_argument("--confirm-disposable-prefix",action="store_true");a=p.parse_args()
    if not a.confirm_disposable_prefix:p.error("explicit dedicated disposable prefix required")
    print(json.dumps(probe(S3Store(a.bucket,a.prefix,a.endpoint,region=a.region,ca_file=a.ca_file)),indent=2))
