"""Versioned deployment plans. GUI and CLI share validated lifecycle functions.
Saving a plan is not applying it; operator explicitly uses separate kubectl CLI.
"""
import copy
from serving_plane import PlaneError,ident
import serving_lifecycle as lc
class ServingAdmin:
    def __init__(self,ledger,templates=None):
        self.ledger=ledger;self.templates={}
        for k,v in (templates or {}).items():
            ident(k);self.templates[k]=lc.validate_spec(v)
        if len(self.templates)>128:raise ValueError("too many serving templates")
    def catalog(self):
        return [{"id":k,"name":s["name"],"model":s["profile"],"engine":s["engine"],"slots":len(s["slots"]),"replicas":s["replicas"],"min_available":s["min_available"]} for k,s in self.templates.items()]
    @staticmethod
    def _result(state):
        last=state["history"][-1]["spec"];prev=state["history"][-2]["spec"] if len(state["history"])>1 else None
        plan=lc.plan_service(last,prev)
        return {"generation":state["generation"],"plan":plan,"state":state,"scope":"desired state only; not applied"}
    def handle(self,body,actor):
        pid=ident(body["id"]);action=body["action"];old=self.ledger.get_plan(pid)
        if action=="get":
            if not old:raise PlaneError(404,"plan_not_found","No saved deployment plan")
            return self._result(old["state"])
        expected=body.get("expected_generation")
        if expected!=(old["generation"] if old else 0):raise PlaneError(409,"plan_conflict","Reload the plan before changing its generation")
        if action in ("create","change"):
            if bool(body.get("template"))==bool(body.get("spec")):raise ValueError("select one reviewed template or advanced proposal spec")
            spec=copy.deepcopy(self.templates[body["template"]]) if body.get("template") else copy.deepcopy(body["spec"])
            if spec["name"]!=pid:raise ValueError("service ID must match the reviewed name")
            if "replicas" in body:spec["replicas"]=body["replicas"]
            if "min_available" in body:spec["min_available"]=body["min_available"]
            if action=="create":
                if old:raise PlaneError(409,"plan_conflict","Plan already exists")
                state=lc.new_state(spec)
            else:
                if not old:raise PlaneError(404,"plan_not_found","No saved plan to change")
                state=lc.change_state(old["state"],spec)
        elif action=="scale":
            if not old:raise PlaneError(404,"plan_not_found","No saved plan to scale")
            state=lc.scale_state(old["state"],body["replicas"],body.get("min_available"))
        elif action=="rollback":
            if not old:raise PlaneError(404,"plan_not_found","No saved plan to roll back")
            state=lc.rollback_state(old["state"],body["generation"])
        else:raise ValueError("unsupported lifecycle action")
        result=self._result(state)
        # Manifest and state are deterministic; only persist validated state,
        # not arbitrary command strings or generated output.
        if old is None or state["generation"]!=old["generation"]:
            self.ledger.save_plan(pid,state["generation"],state,actor,expected)
        return result
