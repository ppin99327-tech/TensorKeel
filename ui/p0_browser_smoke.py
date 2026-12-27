"""Actual Chromium + registry admin HTTP + controller journal, no real hardware."""
import argparse,hashlib,json,os,sys,tempfile,threading,time
from pathlib import Path
from unittest.mock import patch
from playwright.sync_api import sync_playwright,expect
ROOT=Path(__file__).resolve().parents[1];sys.path[:0]=[str(ROOT),str(ROOT/"tests")]
from gateway import create_server
from test_serving_integration import hub
from node_admin import NodeAdmin
from node_enrollment import EnrollmentRegistry,sign_report
from node_admission import sign_decision
from test_node_enrollment import report,KEY
from serving_controller import new_controller,StateStore
from serving_lifecycle import new_state
from test_serving_lifecycle import fixture
from serving_status import CoordinatorStatus

def run(browser_executable=None,output=None):
    errors=[];checks=[]
    if output:output.mkdir(parents=True,exist_ok=True)
    for viewport in ({"width":1440,"height":950},{"width":390,"height":844}):
        with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,{"GF_ENROLL_BROWSER":KEY.hex()}),sync_playwright() as pw:
            root=Path(d);h=hub();admin=NodeAdmin(registry=EnrollmentRegistry(root/"registry.db"),operator_env={"fixture-op":"GF_ENROLL_BROWSER"})
            store=StateStore(root/"ctrl.json");store.initialize(new_controller(new_state(fixture(4,2)),{"min_replicas":1,"max_replicas":4,"queue_high":8,"queue_low":0,"consecutive":3,"cooldown_s":60},mode="fixture"))
            co=CoordinatorStatus(root/"ctrl.json",None)
            tokens={"admin":"browser-fixture-admin","viewer":"browser-fixture-viewer"}
            principals={hashlib.sha256(v.encode()).digest():("admin","admin") if k=="admin" else ("viewer","viewer") for k,v in tokens.items()}
            s=create_server(h,principals,"127.0.0.1",0,node_admin=admin,controller_status=co)
            t=threading.Thread(target=s.serve_forever,daemon=True);t.start()
            browser=pw.chromium.launch(headless=True,**({"executable_path":str(browser_executable)} if browser_executable else {}))
            try:
                page=browser.new_page(viewport=viewport);page.on("pageerror",lambda e:errors.append(str(e)))
                page.goto(f"http://127.0.0.1:{s.server_port}/")
                page.locator("#token").fill(tokens["admin"]);page.locator("#auth button.primary").click()
                page.locator('button[data-view="nodeEnrollView"]').click()
                expect(page.locator("#enrollChallengeBtn")).to_be_enabled(timeout=10000)
                for loc in ("zh","en","ja","es"):
                    page.locator("#lang").select_option(loc)
                    assert page.evaluate("document.documentElement.scrollWidth<=innerWidth+2")
                    page.locator('button[data-view="servingView"]').click();expect(page.locator("#controllerStateTable")).to_contain_text("model-service")
                    assert page.evaluate("document.documentElement.scrollWidth<=innerWidth+2")
                    page.locator('button[data-view="nodeEnrollView"]').click()
                    checks.append({"locale":loc,"viewport":viewport,"views":2})
                page.locator("#lang").select_option("zh")
                page.locator("#enrollNode").fill("node-a");page.locator("#enrollOperator").select_option("fixture-op");page.locator("#enrollChallengeBtn").click()
                expect(page.locator("#enrollChallengeOutput")).to_contain_text("nonce",timeout=10000)
                ch=json.loads(page.locator("#enrollChallengeOutput").text_content())
                env=sign_report(report(at=int(time.time())),ch,KEY)
                page.locator("#enrollEnvelope").fill(json.dumps(env));page.locator("#enrollRegisterBtn").click()
                expect(page.locator("#nodeEnrollGpuTable")).to_contain_text("NVIDIA A100",timeout=10000)
                expect(page.locator("#enrollResult")).to_contain_text("未获调度资格")
                # Exercise actual signed trial approval and revocation via the admin gateway.
                page.on("dialog",lambda dialog:dialog.accept())
                page.locator("#enrollDecision").select_option("approve");page.locator("#enrollChallengeBtn").click()
                expect(page.locator("#enrollChallengeOutput")).to_contain_text('"action": "approve"',timeout=10000)
                ch=json.loads(page.locator("#enrollChallengeOutput").text_content())
                page.locator("#enrollEnvelope").fill(json.dumps(sign_decision(ch,None,"isolated GUI fixture",KEY)));page.locator("#enrollRegisterBtn").click()
                expect(page.locator("#nodeAdmissionTable")).to_contain_text("试运行审核通过",timeout=10000)
                if output:page.screenshot(path=str(output/f"01_节点登记_测试库存_{viewport['width']}.png"),full_page=True,mask=[page.locator("#token"),page.locator("#enrollChallengeOutput"),page.locator("#enrollEnvelope")],mask_color="#e2e8f0")
                page.locator("#enrollDecision").select_option("revoke");page.locator("#enrollChallengeBtn").click()
                expect(page.locator("#enrollChallengeOutput")).to_contain_text('"action": "revoke"',timeout=10000)
                ch=json.loads(page.locator("#enrollChallengeOutput").text_content())
                page.locator("#enrollEnvelope").fill(json.dumps(sign_decision(ch,None,"isolated GUI fixture revoke",KEY)));page.locator("#enrollRegisterBtn").click()
                expect(page.locator("#nodeAdmissionTable")).to_contain_text("已撤销",timeout=10000)
                page.locator('button[data-view="overview"]').click()
                expect(page.locator("#opsTrendState")).to_contain_text("不予估算")
                expect(page.locator("#opsProfileTable")).to_contain_text("matmul")
                if output:page.screenshot(path=str(output/f"03_运维趋势_测试状态_{viewport['width']}.png"),full_page=True,mask=[page.locator("#token")],mask_color="#e2e8f0")
                page.locator('button[data-view="servingView"]').click()
                if output:page.screenshot(path=str(output/f"02_P0协调器_模拟状态_{viewport['width']}.png"),full_page=True,mask=[page.locator("#token"),page.locator("#servingKeySecret")],mask_color="#e2e8f0")
                page.locator("#logout").click();expect(page.locator("#controllerStateTable")).not_to_contain_text("model-service")
                page.locator("#token").fill(tokens["viewer"]);page.locator("#auth button.primary").click()
                page.locator('button[data-view="nodeEnrollView"]').click();expect(page.locator("#nodeEnrollGpuTable")).to_contain_text("NVIDIA A100",timeout=10000)
                expect(page.locator("#enrollChallengeBtn")).to_be_disabled()
                page.close()
            finally:browser.close();s.shutdown();s.server_close();t.join();admin.close();h.close()
    assert not errors,errors
    return {"scope":"actual browser and HTTP registry, signed synthetic inventory/controller fixture only","checks":checks,"actual_enrollment_gui":2,"actual_signed_trial_approve_revoke":2,"ops_status_rendered":2,"page_errors":errors}
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--browser-executable",type=Path);p.add_argument("--screenshots",type=Path);a=p.parse_args();print(json.dumps(run(a.browser_executable,a.screenshots),indent=2))
