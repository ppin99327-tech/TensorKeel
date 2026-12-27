"""Actual Chromium UI acceptance for network planning and local model import.
Synthetic two-card topology and tiny fixture files only; no GPU, no model runtime.
"""
import argparse,json,re,sys,tempfile
from pathlib import Path
from playwright.sync_api import sync_playwright,expect
ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT),str(ROOT/"tests")]
from test_fabric_model_console import ConsoleLab

def run(browser_executable=None,output=None):
    results=[];errors=[]
    if output:output.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory() as d,ConsoleLab(d) as lab,sync_playwright() as pw:
        browser=pw.chromium.launch(headless=True,**({"executable_path":str(browser_executable)} if browser_executable else {}))
        try:
            for viewport in ({"width":1440,"height":960},{"width":390,"height":844}):
                page=browser.new_page(viewport=viewport);page.on("pageerror",lambda e:errors.append(str(e)))
                page.on("dialog",lambda dialog:dialog.accept())
                page.goto(lab.url);page.locator("#token").fill(lab.tokens["admin"]);page.locator("#auth button.primary").click()
                expect(page.locator("#deviceCount")).to_have_text(re.compile(r"2\s*/\s*2"),timeout=10000)
                page.locator('button[data-view="fabric"]').click()
                # Default language is English regardless of browser locale.
                expect(page.locator("html")).to_have_attribute("lang","en-US")
                expect(page.locator("#fabricTable")).to_contain_text("Synthetic fixture (not measured)")
                for locale,html_lang,synthetic_label in (
                    ("zh","zh-CN","模拟数据（非实测）"),
                    ("en","en-US","Synthetic fixture (not measured)"),
                    ("ja","ja-JP","シミュレーション（実測なし）"),
                    ("es","es-ES","Simulado (no medido)"),
                ):
                    page.locator("#lang").select_option(locale)
                    expect(page.locator("html")).to_have_attribute("lang",html_lang)
                    page.locator('button[data-view="fabric"]').click()
                    expect(page.locator("#fabricTable")).to_contain_text(synthetic_label)
                    page.locator("#fabricTransport").select_option("rocev2")
                    expect(page.locator("#fabricPlanBtn")).to_be_enabled()
                    page.locator("#fabricPlanBtn").click()
                    expect(page.locator("#fabricPlanTable")).to_contain_text("GPU-00000000")
                    expect(page.locator("#fabricPlanTable tbody tr")).to_have_count(2)
                    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth+2"),(locale,"fabric",viewport)
                    if output and locale=="zh":
                        page.screenshot(path=str(output/f"01_RDMA拓扑_模拟_{viewport['width']}.png"),full_page=True,mask=[page.locator("#token")],mask_color="#e2e8f0")
                    page.locator('button[data-view="modelCenter"]').click()
                    expect(page.locator("#modelList")).to_be_enabled()
                    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth+2"),(locale,"model",viewport)
                    results.append({"locale":locale,"viewport":viewport,"views":2})
                page.locator("#lang").select_option("zh")
                page.locator("#downloadWizard summary").click()
                page.locator("#repoId").fill("organization/model");page.locator("#repoRevision").fill("a"*40);page.locator("#downloadBtn").click()
                expect(page.locator("#downloadCommand")).to_contain_text("hf download 'organization/model'")
                page.locator("#repoId").fill("org/model;echo");page.locator("#downloadBtn").click()
                expect(page.locator("#downloadCommand")).not_to_contain_text("hf download")
                page.locator("#downloadWizard summary").click()
                # actual local model filesystem install via UI/API; fixture never starts inference.
                page.locator("#modelList").click()
                expect(page.locator("#modelCatalog")).to_contain_text("stage-a",timeout=10000)
                page.locator("#stageId").fill("stage-a");page.locator("#modelPlanBtn").click()
                expect(page.locator("#modelInstallBtn")).to_be_enabled(timeout=10000)
                if output:
                    page.screenshot(path=str(output/f"02_模型安装_审核计划_{viewport['width']}.png"),full_page=True,mask=[page.locator("#token")],mask_color="#e2e8f0")
                page.locator("#modelInstallBtn").click()
                expect(page.locator("#artifactId")).to_have_value(re.compile(r"[0-9a-f]{64}"),timeout=10000)
                expect(page.locator("#modelVerifyBtn")).to_be_enabled()
                page.locator("#modelVerifyBtn").click()
                expect(page.locator("#modelResult")).to_contain_text("true",timeout=10000)
                page.locator("#modelList").click()
                expect(page.locator("#modelCatalog")).to_contain_text("已安装",timeout=10000)
                if output:
                    page.screenshot(path=str(output/f"03_模型安装_目录_{viewport['width']}.png"),full_page=True,mask=[page.locator("#token")],mask_color="#e2e8f0")
                page.locator("#logout").click()
                expect(page.locator("#modelCatalog")).not_to_contain_text("stage-a")
                expect(page.locator("#modelInstallBtn")).to_be_disabled()
                page.locator("#token").fill(lab.tokens["viewer"]);page.locator("#auth button.primary").click()
                expect(page.locator("#modelState")).to_contain_text("仅管理员",timeout=10000)
                expect(page.locator("#modelList")).to_be_disabled()
                page.close()
            assert not errors,errors
            return {"browser":browser.version,"scope":"real browser+HTTP+filesystem; simulated GPU/NIC and synthetic local model artifact only","checks":results,"install_verify_logout_rbac":2,"page_errors":errors}
        finally:browser.close()
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--browser-executable",type=Path);p.add_argument("--screenshots",type=Path);a=p.parse_args();print(json.dumps(run(a.browser_executable,a.screenshots),indent=2))
