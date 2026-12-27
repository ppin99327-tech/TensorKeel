"""Actual browser + disposable CPU lab, no GPU or external services."""
import argparse,json,queue,subprocess,sys,threading,time
from pathlib import Path
from playwright.sync_api import sync_playwright,expect
ROOT=Path(__file__).resolve().parents[1]


def run(executable=None):
    start=time.monotonic()
    process=subprocess.Popen([sys.executable,str(ROOT/"quickstart.py"),"--serve"],cwd=ROOT,
                             stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    try:
        lines=queue.Queue()
        threading.Thread(target=lambda:lines.put(process.stdout.readline()),daemon=True).start()
        try:info=json.loads(lines.get(timeout=60))
        except queue.Empty:raise RuntimeError("CPU lab did not start in 60 seconds")
        measured=round(time.monotonic()-start,3)
        assert info["initial_result"]==[[19,22],[43,50]]
        assert info["workers_started"]==2 and info["no_gpu"] and info["temporary"]
        errors=[];results=[]
        with sync_playwright() as pw:
            browser=pw.chromium.launch(headless=True,**({"executable_path":str(executable)} if executable else {}))
            try:
                for viewport in ((1440,900),(390,844)):
                    page=browser.new_page(viewport={"width":viewport[0],"height":viewport[1]},locale="zh-CN")
                    page.on("pageerror",lambda e:errors.append(str(e)))
                    page.goto(info["url"])
                    expect(page.locator("html")).to_have_attribute("lang","en-US")
                    expect(page.locator("#lang")).to_have_value("en")
                    expect(page.locator("#firstRun")).to_contain_text("Getting started")
                    expect(page.locator("#onboardConnection")).to_contain_text("Connection not verified")
                    expect(page.locator("#onboardNodeStatus")).to_contain_text("has not run")
                    expect(page.locator("#onboardModelStatus")).to_contain_text("has not run")
                    # No implicit mutations or external requests while reading the guide.
                    requests=[]
                    page.on("request",lambda req:requests.append((req.method,req.url)))
                    page.locator("#onboardNode").click()
                    expect(page.locator("#nodeEnrollView")).to_be_visible()
                    page.locator('button[data-view="overview"]').click()
                    page.locator("#onboardModels").click()
                    expect(page.locator("#modelCenter")).to_be_visible()
                    page.locator('button[data-view="overview"]').click()
                    page.locator("#token").fill(info["admin_token"])
                    page.locator("#auth button.primary").click()
                    expect(page.locator("#onboardConnection")).to_contain_text("Authenticated console role")
                    expect(page.locator("#onboardNodeStatus")).to_contain_text("not confirmed")
                    expect(page.locator("#onboardModelStatus")).to_contain_text("not confirmed")
                    assert all(method=="GET" and url.startswith(info["url"]+"/") for method,url in requests),requests
                    for lang,locale,title in (("zh","zh-CN","首次使用"),("ja","ja-JP","初回利用"),("es","es-ES","Primeros pasos"),("en","en-US","Getting started")):
                        page.locator("#lang").select_option(lang)
                        expect(page.locator("html")).to_have_attribute("lang",locale)
                        expect(page.locator("#firstRun")).to_contain_text(title)
                        assert page.evaluate("document.documentElement.scrollWidth<=innerWidth+2")
                        page.reload()
                        expect(page.locator("html")).to_have_attribute("lang",locale)
                        expect(page.locator("#lang")).to_have_value(lang)
                        expect(page.locator("#token")).to_have_value("")
                        assert info["admin_token"] not in page.evaluate("JSON.stringify(localStorage)")
                        results.append({"viewport":viewport,"locale":lang,"reload_persisted":True})
                    page.evaluate("localStorage.setItem('gf_lang','invalid')")
                    page.reload()
                    expect(page.locator("html")).to_have_attribute("lang","en-US")
                    page.close()
            finally:browser.close()
        assert not errors,errors
        return {"scope":"real CPU quickstart and chromium; no GPU, model or production certification",
                "first_verified_receipt_seconds":info["first_verified_receipt_seconds"],
                "cli_wall_seconds":measured,"workers":info["workers_started"],
                "steps_to_cpu_receipt":1,"steps_to_dashboard":3,
                "locale_checks":results,"page_errors":errors}
    finally:
        process.terminate()
        try:process.wait(30)
        except subprocess.TimeoutExpired:process.kill();process.wait()


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--browser-executable",type=Path)
    print(json.dumps(run(p.parse_args().browser_executable),indent=2))
