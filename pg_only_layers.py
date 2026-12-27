"""Inspect every archived final image layer, not just merged rootfs."""
import json,re,sys,tarfile
from pathlib import PurePosixPath
def verify(path):
    def forbidden(name):
        parts=PurePosixPath(name).parts
        b=parts[-1] if parts else ""
        return (b.startswith(("libsqlite3.so","_sqlite3.")) or b=="sqlite3" or
                re.match(r"sqlite-libs-.*\.apk$",b) is not None)
    layers=[]
    with tarfile.open(path,mode="r:*") as outer:
        manifest=json.load(outer.extractfile("manifest.json"))
        if len(manifest)!=1:raise ValueError("exactly one saved image required")
        for layer in manifest[0]["Layers"]:
            count=0
            with tarfile.open(fileobj=outer.extractfile(layer),mode="r|*") as tf:
                for member in tf:
                    count+=1
                    if forbidden(member.name) or (member.issym() and forbidden(member.linkname)) or (member.islnk() and forbidden(member.linkname)):
                        raise ValueError("SQLite artifact remained in final layer: "+member.name)
            layers.append({"path":layer,"entries":count})
    if not layers:raise ValueError("missing final image layers")
    return {"all_layers_inspected":True,"layers":layers,"excluded_sqlite_library_extension_and_package_archive":True}
if __name__=="__main__":print("PGONLY_LAYERS "+json.dumps(verify(sys.argv[1]),separators=(",",":")))
