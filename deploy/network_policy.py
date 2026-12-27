"""Explicit pod/namespace network boundary. No cluster writes or wildcard peers."""
import ipaddress,re

def namespace(name):
    if not isinstance(name,str) or len(name)>63 or not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?",name):
        raise ValueError("explicit Kubernetes namespace required")
    return name

def pod_peer(value):
    if not isinstance(value,dict) or set(value)!={"namespace","labels"}:
        raise ValueError("peer must name namespace and nonempty pod labels")
    ns=namespace(value["namespace"]);labels=value["labels"]
    if not isinstance(labels,dict) or not labels or len(labels)>12:
        raise ValueError("nonempty explicit pod matchLabels required")
    for k,v in labels.items():
        if not isinstance(k,str) or not 1<=len(k)<=253 or not isinstance(v,str) or not 1<=len(v)<=63:
            raise ValueError("invalid label")
        if not re.fullmatch(r"(?:(?:[a-z0-9.-]+)/)?[A-Za-z0-9](?:[A-Za-z0-9_.-]*[A-Za-z0-9])?",k) or not re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9_.-]*[A-Za-z0-9])?",v):
            raise ValueError("invalid label")
    return {"namespaceSelector":{"matchLabels":{"kubernetes.io/metadata.name":ns}},"podSelector":{"matchLabels":dict(labels)}}

def endpoint(value):
    if not isinstance(value,dict) or set(value) not in ({"namespace","labels","port"},{"cidr","port"}):
        raise ValueError("backend requires exact pod peer or single explicit IP and TCP port")
    port=value["port"]
    if type(port) is not int or not 1<=port<=65535:raise ValueError("invalid backend port")
    if "cidr" in value:
        net=ipaddress.ip_network(value["cidr"],strict=True)
        if net.prefixlen!=net.max_prefixlen or net.network_address.is_unspecified or net.network_address.is_loopback or net.network_address.is_link_local or net.network_address.is_multicast:
            raise ValueError("external backend must be one explicit non-local IP")
        peer={"ipBlock":{"cidr":str(net)}}
    else:peer=pod_peer({k:value[k] for k in ("namespace","labels")})
    return {"to":[peer],"ports":[{"protocol":"TCP","port":port}]}

def strict_policies(ns,config,postgres=False):
    section=config.get("network_policy")
    if section is None:return None
    if not isinstance(section,dict) or set(section)-{"mode","clients","dns","postgres","s3"} or section.get("mode")!="strict":
        raise ValueError("network_policy must specify strict mode and known explicit rules")
    clients=section.get("clients")
    if not isinstance(clients,list) or not 1<=len(clients)<=32:raise ValueError("strict network policy requires explicit client peers")
    dns=pod_peer(section.get("dns"))
    if dns["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"]==ns:
        raise ValueError("DNS must be in a separately administered namespace")
    worker=pod_peer({"namespace":ns,"labels":{"app":"gf-worker"}})
    hub=pod_peer({"namespace":ns,"labels":{"app":"gf-hub"}})
    approved=[pod_peer(c) for c in clients]
    # Worker/Hub namespace must be administratively controlled: tenant-supplied
    # Pods must not be admitted here. Forbid same-namespace client selectors.
    if any(c["namespace"]==ns for c in clients):raise ValueError("clients must reside in separate trusted namespaces")
    pg=section.get("postgres");s3=section.get("s3")
    if postgres!=(pg is not None):raise ValueError("strict PostgreSQL allowlist must match the actual database mode")
    if ((config.get("result_storage") or {}).get("kind")=="s3")!=(s3 is not None):
        raise ValueError("strict S3 allowlist must match actual result storage")
    dns_rule={"to":[dns],"ports":[{"protocol":"UDP","port":53},{"protocol":"TCP","port":53}]}
    hub_egress=[dns_rule]
    for backend in (pg,s3):
        if backend is not None:
            if not isinstance(backend,list) or not 1<=len(backend)<=16:raise ValueError("backend requires bounded explicit endpoint list")
            hub_egress.extend(endpoint(e) for e in backend)
    def policy(name,label,ingress,egress):
        return {"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":name,"namespace":ns},"spec":{"podSelector":{"matchLabels":label},"policyTypes":["Ingress","Egress"],"ingress":ingress,"egress":egress}}
    return [
        policy("gf-hub-private",{"app":"gf-hub"},[{"from":[worker,*approved],"ports":[{"protocol":"TCP","port":8090}]}],hub_egress),
        policy("gf-worker-private",{"app":"gf-worker"},[],[dns_rule,{"to":[hub],"ports":[{"protocol":"TCP","port":8090}]}])
    ]
