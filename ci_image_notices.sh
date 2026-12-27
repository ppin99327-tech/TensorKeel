#!/usr/bin/env bash
# Compare original project notices with actual final image files.
set -euo pipefail
image="${1:?local image ID required}"
[[ "$image" =~ ^sha256:[a-f0-9]{64}$ ]]
expected="$(sha256sum LICENSE NOTICE THIRD_PARTY_NOTICES.md)"
# Exact image content checked without external network, engine execution, or GPU.
observed="$(docker run --pull=never --rm --network none --cap-drop=ALL --security-opt=no-new-privileges --entrypoint python3 "$image" -c 'import hashlib,pathlib
for n in ("LICENSE","NOTICE","THIRD_PARTY_NOTICES.md"):
 print(hashlib.sha256((pathlib.Path("/app")/n).read_bytes()).hexdigest()+"  "+n)')"
[[ "$observed" == "$expected" ]] || { echo "Project license/notice files differ or absent from final OCI image" >&2; exit 1; }
echo "OCI_PROJECT_NOTICES_VERIFIED $image"
