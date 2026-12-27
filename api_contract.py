"""Single source of route-level API permissions and OpenAPI 3.1 envelope schemas.

Domain validations (quota, enrollment, leases, profile payload) remain in Hub.
No new runtime dependency. OpenAPI describes all current gateway routes.
"""
import re
from urllib.parse import urlsplit
ADMIN=("admin","operator","viewer")
WRITE=("admin","operator")
READ=("tenant","tenant_read")
SUBMIT=("tenant","tenant_submit")
WORKER=("worker",)
OBS=("hardware_observer",)
PUBLIC=()
OBJ={"type":"object"}
ARR={"type":"array","items":OBJ}
ANY={}
STRING={"type":"string","minLength":1,"maxLength":128}
LONG={"type":"string","minLength":1,"maxLength":512}
BOOL={"type":"boolean"}
NUMBER={"type":"number"}
NULLABLE_OBJ={"type":["object","null"]}
def obj(required=None,optional=None):
    return {"type":"object","properties":{**(required or {}),**(optional or {})},"required":list(required or {}),"additionalProperties":False}
def response(fields):
    return {"type":"object","properties":fields,"required":list(fields)}
SESSION={"session":STRING}
EVENT_BODY=obj({"session":STRING,"lease":STRING,"job":STRING,"seq":{"type":"integer","minimum":1,"maximum":2048},"text":{"type":"string","minLength":1,"maxLength":262144}})
ROUTES={}
def add(method,path,roles,result=OBJ,body=None,status=200,media="application/json",parameters=()):
    ROUTES[(method,path)]={"roles":roles,"result":result,"body":body,"status":status,"media":media,"parameters":parameters}
def q(name,schema,location="query",required=False):
    return {"name":name,"in":location,"required":required,"schema":schema}
add("GET","/",PUBLIC,{"type":"string"},media="text/html")
add("GET","/openapi.json",PUBLIC,OBJ)
add("GET","/healthz",PUBLIC,response({"status":STRING,"hardware_verified":BOOL}))
add("GET","/readyz",PUBLIC,response({"ready":BOOL}))
add("GET","/v1/models",READ,OBJ)
for serving_path in ("/v1/chat/completions","/v1/completions","/v1/embeddings","/v1/rerank","/v1/messages"):
    add("POST",serving_path,SUBMIT,OBJ,OBJ,parameters=(q("Idempotency-Key",STRING,"header",True),))
add("GET","/v1/serving/usage",READ,OBJ)
add("GET","/admin/serving",ADMIN,OBJ)
add("GET","/admin/node-enrollment",ADMIN,OBJ)
add("POST","/admin/node-enrollment",("admin",),OBJ,obj({"action":{"type":"string","enum":["challenge","register","admission-challenge","admission-transition"]}},{"node_id":STRING,"operator":STRING,"revision":{"type":"integer","minimum":1,"maximum":2147483647},"envelope":OBJ,"decision":{"type":"string","enum":["approve","revoke"]}}))
add("GET","/admin/serving/controller-status",ADMIN,OBJ)
add("GET","/admin/serving/keys",("admin",),OBJ)
add("POST","/admin/serving/keys",("admin",),OBJ,obj({"action":{"type":"string","enum":["issue","revoke"]}},{"id":STRING,"tenant":STRING,"scope":{"type":"string","enum":["read","submit","full"]},"label":{"type":"string","minLength":1,"maxLength":64},"days":{"type":"integer","minimum":1,"maximum":90}}))
add("POST","/admin/serving/reconcile",("admin",),OBJ,obj({"id":STRING,"confirmed":BOOL,"reason":LONG}))
add("POST","/admin/serving/plan",("admin",),OBJ,obj({"action":{"type":"string","enum":["create","change","scale","rollback","get"]},"id":STRING},{"spec":OBJ,"template":STRING,"replicas":{"type":"integer","minimum":0,"maximum":128},"min_available":{"type":"integer","minimum":0,"maximum":128},"generation":{"type":"integer","minimum":1,"maximum":10000},"expected_generation":{"type":"integer","minimum":0,"maximum":10000}}))
add("GET","/v1/usage",READ,response({"tenant":STRING,"today":ARR,"quota":OBJ,"llm_usage":OBJ}))
add("GET","/v1/jobs/{id}",READ,response({"id":STRING,"profile":STRING,"status":{"type":"string","enum":["queued","running","succeeded","failed","lost","cancelled","expired"]},"result":ANY,"result_expired":BOOL,"attempts":{"type":"integer"},"lost_attempts":{"type":"integer"}}))
add("GET","/v1/jobs/{id}/events",READ,{"type":"string"},media="text/event-stream",parameters=(q("Last-Event-ID",{"type":"integer","minimum":0,"maximum":2048},"header"),q("after",{"type":"integer","minimum":0,"maximum":2048})))
add("POST","/v1/jobs",SUBMIT,response({"id":STRING}),obj({"profile":STRING,"payload":OBJ}),202,parameters=(q("Idempotency-Key",STRING,"header",True),))
add("POST","/v1/jobs/{id}/cancel",("tenant",),response({"cancelled":BOOL}),obj())
for path in ("faults","performance","decisions","events","llm-metrics"):
    add("GET","/admin/"+path,ADMIN,ARR)
add("GET","/admin/history",ADMIN,ARR,parameters=(q("node",STRING),q("hours",{"type":"integer","enum":[1,6,24,168]})))
add("GET","/admin/ops-overview",ADMIN,OBJ)
add("GET","/admin/resource-accounting",("admin","operator"),response({"scope":STRING,"static":OBJ,"serving":OBJ,"hardware_verified":BOOL,"physical_gpu_cost_available":BOOL,"actual_savings_yuan":{"type":["number","null"]},"actions_executed":{"type":"integer"}}))
add("GET","/admin/enterprise-planning",ADMIN,OBJ)
add("GET","/admin/diagnostic-summary",ADMIN,OBJ)
add("POST","/admin/diagnostic-export",WRITE,response({"schema":{"type":"string","enum":["tk-support-export-v1"]},"scope":{"type":"string","enum":["AGGREGATE_ONLY_NO_CUSTOMER_RECORDS"]},"diagnostic":OBJ,"triage":ARR,"sha256":{"type":"string","pattern":"^[0-9a-f]{64}$","minLength":64,"maxLength":64}}),obj())
add("POST","/admin/capacity-plan",("admin",),OBJ,obj({"pool":{"type":"string","enum":["static","serving"]},"profile":STRING,"demand_per_minute":NUMBER,"sla_p90_seconds":NUMBER,"reserve_fraction":NUMBER,"benchmark":obj({"profile":STRING,"scope":{"type":"string","enum":["operator_measured"]},"sample_count":{"type":"integer","minimum":1,"maximum":1000000000},"observed_at":NUMBER,"per_unit_per_minute":NUMBER,"p90_seconds":NUMBER})},{"topology":OBJ,"price":obj({"currency":STRING,"per_unit_hour":NUMBER,"billable_hours":NUMBER})}))
add("GET","/admin/summary",ADMIN,response({"workers":ARR,"tenants":ARR,"queues":ARR,"organizations":ARR,"storage":OBJ,"compliance":OBJ,"control_plane":OBJ,"hardware_isolation":BOOL}))
add("GET","/admin/rollout",ADMIN,response({"active":NULLABLE_OBJ,"workers":ARR}))
add("GET","/admin/worker-completions",ADMIN,response({"day":{"type":"integer"},"completed":{"type":"object","additionalProperties":{"type":"integer","minimum":0}}}))
add("GET","/admin/fabric",ADMIN,OBJ)
add("POST","/admin/fabric-plan",ADMIN,OBJ,obj({"gpus":{"type":"integer","minimum":1,"maximum":128},"profile":STRING,"trust_domain":{"type":"string","maxLength":128},"transport":{"type":"string","enum":["tcp","infiniband","rocev2"]}},{"fabric_id":STRING,"min_nodes":{"type":"integer","minimum":1,"maximum":128},"max_nodes":{"type":"integer","minimum":1,"maximum":128},"min_rate_gbps":{"type":"number","minimum":1,"maximum":100000},"require_same_numa":BOOL,"rdma_resource":LONG}))
add("GET","/admin/model-center",("admin",),OBJ)
add("POST","/admin/model-center",("admin",),OBJ,obj({"action":{"type":"string","enum":["plan","install","list","verify","publish","fetch","repository_catalog","cache_catalog"]},"spec":OBJ}),202)
add("GET","/admin/identity",ADMIN,response({"role":STRING,"name":STRING,"can_operate":BOOL}))
add("GET","/admin/metrics",ADMIN+("metrics",),{"type":"string"},media="text/plain")
add("POST","/admin/rollout-begin",WRITE,OBJ,obj({"worker":STRING,"rollout_id":STRING,"expected_session":STRING,"minimum_remaining":{"type":"integer","minimum":1,"maximum":127},"reason":LONG}))
add("POST","/admin/rollout-complete",WRITE,OBJ,obj({"worker":STRING,"rollout_id":STRING,"new_session":STRING,"old_process_stopped":BOOL,"accept_unknown_departure":BOOL,"reason":LONG}))
add("POST","/admin/maintenance",WRITE,OBJ,obj({"worker":STRING,"drained":BOOL,"reason":LONG}))
add("POST","/admin/node-maintenance",WRITE,OBJ,obj({"node":STRING,"drained":BOOL,"reason":LONG}))
add("POST","/admin/fault-clear",WRITE,OBJ,obj({"id":STRING,"reason":LONG,"verified":BOOL}))
add("POST","/admin/recover-worker",WRITE,OBJ,obj({"worker":STRING,"reason":LONG,"old_process_stopped":BOOL}))
add("POST","/hardware/event",OBS,OBJ,obj({"event_id":STRING,"scope":{"type":"string","enum":["gpu","node","rack","power_domain"]},"target":STRING,"code":STRING,"detail":LONG}))
add("POST","/worker/register",WORKER,response({"state":STRING,"profile":STRING,"physical_id":STRING}),obj({**SESSION,"physical_id":STRING},{"telemetry":NULLABLE_OBJ,"kv_cache":NULLABLE_OBJ,"slice_layout_sha256":{"type":"string","pattern":"^[0-9a-f]{64}$","minLength":64,"maxLength":64}}))
add("POST","/worker/depart",WORKER,response({"departed":BOOL,"duplicate":BOOL}),obj(SESSION))
add("POST","/worker/heartbeat",WORKER,response({"state":STRING}),obj(SESSION,{"telemetry":NULLABLE_OBJ,"kv_cache":NULLABLE_OBJ}))
add("POST","/worker/claim",WORKER,response({"jobs":ARR}),obj({**SESSION,"poll_id":STRING},{"wait_seconds":{"type":"integer","minimum":0,"maximum":5}}))
add("POST","/worker/event",WORKER,OBJ,EVENT_BODY)
add("POST","/worker/finish",WORKER,response({"accepted":BOOL,"duplicate":BOOL}),obj({**SESSION,"lease":STRING,"outcomes":{"type":"array","items":OBJ,"maxItems":64},"elapsed":{"type":"number","minimum":0}}))
def route(method,target):
    try:p=urlsplit(target)
    except ValueError:return None
    if p.scheme or p.netloc or p.fragment:return None
    for (m,path),r in ROUTES.items():
        if m!=method:continue
        regex=re.escape(path).replace(r"\{id\}",r"[^/?#]{1,128}")
        if re.fullmatch(regex,p.path) and (not p.query or path in ("/admin/history","/v1/jobs/{id}/events")):return r
    return None
def validate(value,schema):
    """Validate only the documented envelope; domain-owned nested payloads remain open."""
    import math
    types=schema.get("type")
    if types is None:return
    if isinstance(types,str):types=[types]
    type_names={dict:"object",list:"array",str:"string",bool:"boolean",int:"integer",float:"number",type(None):"null"}
    kind=type_names.get(type(value))
    if kind not in types and not(kind=="integer" and "number" in types):raise ValueError("invalid JSON field type")
    if "enum" in schema and value not in schema["enum"]:raise ValueError("invalid JSON field value")
    if kind=="string":
        if not schema.get("minLength",0)<=len(value)<=schema.get("maxLength",len(value)):raise ValueError("invalid JSON field length")
        if "pattern" in schema and re.search(schema["pattern"],value) is None:raise ValueError("invalid JSON field pattern")
    if kind in ("integer","number"):
        if kind=="number" and not math.isfinite(value):raise ValueError("nonfinite JSON number")
        if value<schema.get("minimum",value) or value>schema.get("maximum",value):raise ValueError("invalid JSON numeric range")
    if kind=="object":
        props=schema.get("properties",{})
        if not set(schema.get("required",())).issubset(value):raise ValueError("missing required JSON field")
        if schema.get("additionalProperties") is False and set(value)-set(props):raise ValueError("unknown JSON field")
        for name,v in value.items():
            if name in props:validate(v,props[name])
    if kind=="array":
        if len(value)>schema.get("maxItems",len(value)):raise ValueError("too many JSON items")
        for item in value:validate(item,schema.get("items",{}))
def document():
    paths={}
    for (method,path),r in ROUTES.items():
        params=list(r["parameters"])
        if "{id}" in path:params.append(q("id",STRING,"path",True))
        if set(r["roles"]) & {"operator","viewer","tenant","tenant_read","tenant_submit"}:
            params.append({**q("X-GPU-Fabric-Identity",{"type":"string","enum":["oauth2"]},"header"),"description":"Optional configured enterprise token introspection. Omit for existing scoped token auth; no external worker/observer/metrics identity."})
        success={"description":"Success","content":{r["media"]:{"schema":r["result"]}}}
        error={"description":"Request rejected; see error message","content":{"application/json":{"schema":response({"error":{"type":"string"}})}}}
        statuses={str(r["status"]):success}
        if path=="/readyz":statuses["503"]=success
        elif r["roles"]:statuses.update({str(c):error for c in (400,401,403,404,413,415,503)})
        op={"operationId":method.lower()+"_"+re.sub(r"[^a-zA-Z0-9]+","_",path).strip("_"),"security":[{"bearerAuth":[]}] if r["roles"] else [],"x-roles":list(r["roles"]),"responses":statuses}
        if path in ("/v1/chat/completions","/v1/completions","/v1/embeddings","/v1/rerank","/v1/messages","/v1/models"):
            op["description"]="Opt-in reviewed text-serving compatibility subset. Idempotency-Key required for writes; unsupported features fail closed."
            for code in (409,429,502,504):statuses[str(code)]={"description":"Serving error","content":{"application/json":{"schema":OBJ}}}
            for code in (400,401,403,404,413,415,503):statuses[str(code)]={"description":"Serving error","content":{"application/json":{"schema":OBJ}}}
            if path in ("/v1/chat/completions","/v1/completions","/v1/messages"):success["content"]["text/event-stream"]={"schema":{"type":"string"}}
            if path=="/v1/messages":
                op["security"].append({"anthropicKey":[]})
                params.append(q("anthropic-version",{"type":"string","enum":["2023-06-01"]},"header",True))
        if path=="/":op["operationId"]="get_dashboard"
        if params:op["parameters"]=params
        if r["body"] is not None:op["requestBody"]={"required":True,"content":{"application/json":{"schema":r["body"]}}}
        paths.setdefault(path,{})[method.lower()]=op
    return {"openapi":"3.1.0","info":{"title":"TensorKeel Gateway","version":"1.0.0-rc2","description":"Application-layer resource pool. Profile-specific nested payload and result fields are validated by the runtime."},"paths":paths,"components":{"securitySchemes":{"bearerAuth":{"type":"http","scheme":"bearer"},"anthropicKey":{"type":"apiKey","in":"header","name":"x-api-key"}}}}
if __name__=="__main__":
    import json
    print(json.dumps(document(),indent=2))
