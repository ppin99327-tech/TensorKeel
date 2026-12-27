"""Real headless-browser check against synthetic 128-card HTTP dashboard.
Requires Playwright + installed Chromium. Explicit failure when browser unavailable.
"""
import argparse,json,os,re,socket,subprocess,sys,tempfile,time,datetime
from pathlib import Path
from playwright.sync_api import sync_playwright,expect
ROOT=Path(__file__).resolve().parents[1]
def run(output,browser_executable=None):
    with socket.socket() as s:s.bind(("127.0.0.1",0));port=s.getsockname()[1]
    p=subprocess.Popen([sys.executable,"demo_console.py","--port",str(port)],cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    errors=[]
    try:
        assert "SIMULATION ONLY" in p.stdout.readline()
        token=p.stdout.readline().strip().split("temporary demo token: ",1)[1]
        with sync_playwright() as pw:
            browser=pw.chromium.launch(headless=True,**({'executable_path':str(browser_executable)} if browser_executable else {}))
            try:
                results=[]
                for width,height in ((1440,900),(1280,720),(390,844)):
                    page=browser.new_page(viewport={"width":width,"height":height})
                    page.on("pageerror",lambda error:errors.append(str(error)))
                    page.goto(f"http://127.0.0.1:{port}/",wait_until="domcontentloaded")
                    spec=page.request.get(f"http://127.0.0.1:{port}/openapi.json").json()
                    assert page.locator("#productVersion").text_content()=="TensorKeel v"+spec["info"]["version"]
                    page.locator("#token").fill(token);page.locator("#auth button.primary").click()
                    page.locator("#deviceCount").wait_for(state="attached")
                    expect(page.locator("#deviceCount")).to_have_text(re.compile(r"128\s*/\s*128"),timeout=30000)
                    for lang,locale in (("zh","zh-CN"),("en","en-US"),("ja","ja-JP"),("es","es-ES")):
                        page.locator("#lang").select_option(lang)
                        assert page.locator("html").get_attribute("lang")==locale
                        for view in ("overview","planningView","devices","nodeEnrollView","governance","inference","fabric","servingView","modelCenter","economy","faultCenter","storage","compliance","audit"):
                            page.locator(f'button[data-view="{view}"]').click()
                            assert page.locator("#"+view).is_visible(),view
                            assert page.locator("#"+view+" h1").inner_text().strip(),view
                            assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth + 2"),(lang,view,width)
                            if view=="devices":assert page.locator("#deviceTable tbody tr").count()==128
                        if lang=="zh":
                            page.locator('button[data-view="planningView"]').click()
                            expect(page.locator("#planKpis")).to_contain_text("观测可信度",timeout=15000)
                            page.locator("#planPool").select_option("static")
                            expect(page.locator("#planProfile option").first).to_have_attribute("value","matmul",timeout=10000)
                            page.locator("#planDemand").fill("60");page.locator("#planUnitRate").fill("30")
                            page.locator("#planSla").fill("3");page.locator("#planMeasuredP90").fill("1")
                            page.locator("#planSamples").fill("20")
                            measured=(datetime.datetime.now()-datetime.timedelta(minutes=3)).strftime("%Y-%m-%dT%H:%M")
                            page.locator("#planMeasuredAt").fill(measured)
                            page.locator("#planAttest").check()
                            page.locator("#planCalculate").click()
                            expect(page.locator("#planResult")).to_contain_text("建议运行单位",timeout=15000)
                            expect(page.locator("#planResult strong").first).to_have_text("3")
                            with page.expect_download() as d:page.locator("#planExport").click()
                            diag=json.loads(Path(d.value.path()).read_text())
                            assert diag["schema"]=="tk-support-export-v1" and diag["scope"]=="AGGREGATE_ONLY_NO_CUSTOMER_RECORDS"
                            assert "profile" not in diag["diagnostic"] and not diag["diagnostic"]["hardware_verified"]
                            assert re.fullmatch(r"[0-9a-f]{64}",diag["sha256"]) and isinstance(diag["triage"],list)
                            if output:page.screenshot(path=str(output/f"planning-{width}.png"),full_page=True,mask=[page.locator("#token")],mask_color="#e2e8f0")
                        page.locator('button[data-view="overview"]').click()
                        if output:
                            output.mkdir(parents=True,exist_ok=True);page.screenshot(path=str(output/f"{lang}-{width}.png"),full_page=True)
                        results.append({"locale":lang,"viewport":[width,height],"pages":14,"synthetic_inventory":128})
                    page.locator("#token").fill("invalid")
                    assert page.locator("#deviceTable tbody tr").count()==0
                    page.locator("#auth button.primary").click()
                    expect(page.locator("#status")).to_have_class(re.compile(r"\berror\b"),timeout=30000)
                    assert page.locator("#deviceTable tbody tr").count()==0
                    assert "invalid" not in page.evaluate("JSON.stringify(localStorage)")
                    page.close()
                # Use a separate actual Hub fixture for the new heterogeneous
                # model row, lifecycle labels and model/slice search filtering.
                model_checks=check_models(browser,output,errors)
                assert not errors,errors
                return {"scope":"real headless browser; simulated GPU telemetry only","browser_version":browser.version,"product_version_matches_api":True,"checks":results,"model_slice_checks":model_checks,"page_errors":errors}
            finally:browser.close()
    finally:
        p.terminate()
        try:p.wait(5)
        except subprocess.TimeoutExpired:p.kill();p.wait()
def check_models(browser,output,errors):
    with socket.socket() as s:s.bind(("127.0.0.1",0));port=s.getsockname()[1]
    p=subprocess.Popen([sys.executable,"demo_console.py","--port",str(port),"--model-slices"],cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    results=[]
    try:
        assert "SIMULATION ONLY" in p.stdout.readline()
        token=p.stdout.readline().strip().split("temporary demo token: ",1)[1]
        for width,height in ((1440,900),(390,844)):
            page=browser.new_page(viewport={"width":width,"height":height})
            try:
                page.on("pageerror",lambda error:errors.append(str(error)))
                page.goto(f"http://127.0.0.1:{port}/",wait_until="domcontentloaded")
                page.locator("#token").fill(token);page.locator("#auth button.primary").click()
                expect(page.locator("#deviceCount")).to_have_text(re.compile(r"1\s*/\s*1"),timeout=30000)
                for lang,locale in (("zh","zh-CN"),("en","en-US"),("ja","ja-JP"),("es","es-ES")):
                    page.locator("#lang").select_option(lang);page.locator('button[data-view="devices"]').click()
                    assert page.locator("html").get_attribute("lang")==locale
                    row=page.locator("#deviceTable tbody tr")
                    expect(row).to_have_count(1)
                    for expected in ("model-a","model-b","alpha-model","beta-model","28672 MiB"):
                        expect(row).to_contain_text(expected)
                    for query in ("model-b","beta-model","beta"):
                        page.locator("#search").fill(query);expect(row).to_have_count(1)
                    page.locator("#search").fill("no-such-model");expect(row.filter(has_text="model-b")).to_have_count(0)
                    page.locator("#search").fill("");expect(row).to_have_count(1)
                    assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth + 2")
                    if output:page.screenshot(path=str(output/f"model-slices-{lang}-{width}.png"),full_page=True)
                    results.append({"locale":lang,"viewport":[width,height],"physical_workers":1,"model_profiles":2,"slice_rows_and_search":True})
            finally:page.close()
        return results
    finally:
        p.terminate()
        try:p.wait(5)
        except subprocess.TimeoutExpired:p.kill();p.wait()

if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--screenshots",type=Path);p.add_argument("--browser-executable",type=Path,help="optional approved local Chromium/headless-shell binary");a=p.parse_args();print(json.dumps(run(a.screenshots,a.browser_executable),indent=2))
