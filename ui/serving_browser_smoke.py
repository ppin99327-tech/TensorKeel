"""Real Chromium + integrated gateway + private fixture serving engines.
No real GPU, model runtime, deployment, or vendor network.
"""
import argparse,json,re,sys
from pathlib import Path
from playwright.sync_api import sync_playwright,expect
ROOT=Path(__file__).resolve().parents[1];sys.path[:0]=[str(ROOT),str(ROOT/"tests")]
from test_serving_integration import ServingLab,chat

def run(browser_executable=None,output=None):
    errors=[];checks=[]
    if output:output.mkdir(parents=True,exist_ok=True)
    for viewport in ({"width":1440,"height":950},{"width":390,"height":844}):
        with ServingLab() as lab,sync_playwright() as pw:
            # Real bounded protocol call produces actual receipt and token counts from HTTP fixture.
            assert lab.request("/v1/chat/completions",chat(),idem="browser-fixture")[0]==200
            browser=pw.chromium.launch(headless=True,**({"executable_path":str(browser_executable)} if browser_executable else {}))
            try:
                page=browser.new_page(viewport=viewport);page.on("pageerror",lambda e:errors.append(str(e)))
                page.on("dialog",lambda d:d.accept())
                page.goto(lab.url);page.locator("#token").fill(lab.tokens["admin"]);page.locator("#auth button.primary").click()
                page.locator('button[data-view="servingView"]').click()
                expect(page.locator("#servingReplicas")).to_contain_text("engine-a",timeout=10000)
                for locale in ("zh","en","ja","es"):
                    page.locator("#lang").select_option(locale)
                    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth+2"),(locale,viewport)
                    expect(page.locator("#servingPlanBtn")).to_be_enabled()
                    checks.append({"locale":locale,"viewport":viewport,"page":True})
                page.locator("#lang").select_option("zh")
                if output:page.screenshot(path=str(output/f"01_模型服务与网关_模拟_{viewport['width']}.png"),full_page=True,mask=[page.locator("#token"),page.locator("#servingKeySecret")],mask_color="#e2e8f0")
                page.locator("#servingTemplate").select_option("reviewed-vllm")
                expect(page.locator("#servingId")).to_have_value("model-service")
                page.locator("#servingPlanBtn").click()
                expect(page.locator("#servingPlanState")).to_contain_text("1",timeout=10000)
                page.locator("#servingAction").select_option("scale");page.locator("#servingReplicasInput").fill("0");page.locator("#servingMin").fill("0");page.locator("#servingPlanBtn").click()
                expect(page.locator("#servingPlanState")).to_contain_text("2",timeout=10000)
                page.locator("#servingAction").select_option("rollback");page.locator("#servingPlanBtn").click()
                expect(page.locator("#servingPlanState")).to_contain_text("3",timeout=10000)
                if output:page.screenshot(path=str(output/f"02_版本回滚规划_未部署_{viewport['width']}.png"),full_page=True,mask=[page.locator("#token"),page.locator("#servingKeySecret")],mask_color="#e2e8f0")
                page.locator("#servingKeyTenant").select_option("team-a");page.locator("#servingKeyLabel").fill("test-only");page.locator("#servingKeyScope").select_option("read");page.locator("#servingKeyIssueBtn").click()
                expect(page.locator("#servingKeySecret")).to_have_value(re.compile(r"gfsk_[A-Za-z0-9_-]{43}"),timeout=10000)
                key=lab.p.ledger.list_keys()[0]["id"]
                expect(page.locator("#servingKeyTable")).to_contain_text(key,timeout=10000)
                page.locator("#servingKeyClear").click();expect(page.locator("#servingKeySecret")).to_have_value("")
                page.locator("#servingKeyRevokeId").fill(key);page.locator("#servingKeyRevokeBtn").click()
                expect(page.locator("#servingKeyTable")).to_contain_text("过期/撤销",timeout=10000)
                page.locator("#logout").click()
                expect(page.locator("#servingReplicas")).not_to_contain_text("engine-a")
                expect(page.locator("#servingPlanBtn")).to_be_disabled()
                expect(page.locator("#servingKeyIssueBtn")).to_be_disabled()
                page.locator("#token").fill(lab.tokens["viewer"]);page.locator("#auth button.primary").click()
                expect(page.locator("#servingReplicas")).to_contain_text("engine-a",timeout=10000)
                expect(page.locator("#servingPlanBtn")).to_be_disabled()
                expect(page.locator("#servingKeyIssueBtn")).to_be_disabled()
                page.close()
            finally:browser.close()
    assert not errors,errors
    return {"scope":"real browser, integrated HTTP, test fixture engines, desired plans only","checks":checks,"plan_scale_rollback_and_keys":2,"page_errors":errors}
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--browser-executable",type=Path);p.add_argument("--screenshots",type=Path);a=p.parse_args();print(json.dumps(run(a.browser_executable,a.screenshots),indent=2))
