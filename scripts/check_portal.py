"""Verify eight portfolio routes, progressive disclosure and every evidence detail."""
from functools import partial
import json
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

from playwright.sync_api import sync_playwright, expect

ROOT=Path(__file__).resolve().parents[1]
SNAP=json.loads((ROOT/"frontend/data/snapshot.json").read_text())
REPO=json.loads((ROOT/"frontend/data/distribution.json").read_text())["repository"]
CAPS=SNAP["release_index"]["capabilities"]
PAGES={
    "Overview":"Verified engineering outcomes",
    "Architecture":"Execution and data planes",
    "Data Pipelines":"Batch, streaming and orchestration",
    "Data Platform":"Storage, modeling and serving",
    "Performance":"Measured engineering comparisons",
    "Reliability":"Quality and recovery",
    "Platform Engineering":"Infrastructure and control plane",
    "Evidence & Docs":"Evidence registry",
}

def fits(page,name,width):
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth + 1"),f"page overflow {width} {name}"
    assert "undefined" not in page.locator("#content").inner_text(),name

def check():
    out=ROOT/"data"/"portal_screenshots"
    out.mkdir(parents=True,exist_ok=True)
    handler=partial(SimpleHTTPRequestHandler,directory=str(ROOT/"frontend"))
    with ThreadingHTTPServer(("127.0.0.1",0),handler) as server:
        thread=Thread(target=server.serve_forever,daemon=True)
        thread.start()
        url=f"http://127.0.0.1:{server.server_port}/"
        try:
            with sync_playwright() as p:
                browser=p.chromium.launch(headless=True)
                for width,height in ((1440,1000),(390,844)):
                    page=browser.new_page(viewport={"width":width,"height":height})
                    errors=[]
                    page.on("pageerror",lambda error: errors.append(str(error)))
                    page.goto(url)
                    expect(page.locator("#nav a")).to_have_count(8)
                    expect(page.locator("header a")).to_have_attribute("href",REPO)
                    expect(page.locator(".hero .eyebrow")).to_contain_text(SNAP["release_index"]["target_version"])
                    for name,heading in PAGES.items():
                        page.locator("#nav").get_by_role("link",name=name,exact=True).click()
                        expect(page.locator("h1")).to_have_text(name)
                        expect(page.get_by_role("heading",name=heading,exact=True)).to_be_visible()
                        expect(page.locator("#nav a[aria-current=page]")).to_have_text(name)
                        fits(page,name,width)
                        assert page.title()==name+" | NEXUS"
                        assert page.locator("details.experiment[open]").count()==0
                        if name=="Overview":
                            expect(page.get_by_text("Engineering stack",exact=True)).to_be_visible()
                            expect(page.locator("#evidence-search")).to_have_count(0)
                        if name=="Architecture":
                            for plane in ("Data plane","Control plane","Evidence plane"):
                                expect(page.get_by_role("heading",name=plane,exact=True)).to_be_visible()
                        if name=="Performance":
                            expect(page.get_by_role("heading",name="Equivalent ClickHouse aggregation",exact=True)).to_be_visible()
                            expect(page.locator(".comparison-bar")).to_have_count(6)
                        if name=="Reliability":
                            expect(page.get_by_role("heading",name="Worker recovery sequence",exact=True)).to_be_visible()
                            detail=page.locator("details.experiment").filter(has_text="Bounded control plane and audited execution")
                            detail.locator(":scope > summary").click()
                            expect(detail.get_by_text("Retried tasks",exact=True)).to_be_visible()
                            expect(detail.locator(".kpi").filter(has_text="Retried tasks").locator("strong")).to_have_text("1")
                            fits(page,name,width)
                            detail.locator(":scope > summary").click()
                        if name in ("Data Pipelines","Data Platform","Performance","Platform Engineering"):
                            detail=page.locator("details.experiment").first
                            detail.locator(":scope > summary").click()
                            expect(detail).to_have_attribute("open","")
                            fits(page,name,width)
                            detail.locator(":scope > summary").click()
                        if name=="Evidence & Docs":
                            search=page.get_by_role("searchbox",name="Search evidence")
                            mode=page.get_by_role("combobox",name="Evidence mode")
                            expect(page.get_by_text(f"{len(CAPS)} of {len(CAPS)} verified capability groups",exact=True)).to_be_visible()
                            for query in ("S3 conditional","Direct S3 lakehouse","Trino federation"):
                                search.fill(query)
                                expect(page.get_by_text(f"1 of {len(CAPS)} verified capability groups",exact=True)).to_be_visible()
                            search.fill("no-such-evidence")
                            expect(page.get_by_text("No matching evidence.",exact=True)).to_be_visible()
                            search.fill("")
                            for m in sorted({c["mode"] for c in CAPS}):
                                mode.select_option(m)
                                count=sum(c["mode"]==m for c in CAPS)
                                expect(page.get_by_text(f"{count} of {len(CAPS)} verified capability groups",exact=True)).to_be_visible()
                            mode.select_option("all")
                            for cap in CAPS:
                                page.get_by_role("link",name=cap["name"],exact=True).click()
                                expect(page.get_by_role("heading",name=cap["name"],exact=True)).to_be_visible()
                                expect(page.get_by_role("heading",name="Experiment scope",exact=True)).to_be_visible()
                                archive=page.get_by_role("link",name="Archived evidence",exact=True)
                                expect(archive).to_be_visible()
                                href=archive.get_attribute("href")
                                response=page.request.get(url+href)
                                assert response.ok,href
                                receipt=response.json()
                                assert receipt["workflow"]["conclusion"]=="success"
                                assert receipt["report"]["workflow_run_id"]==cap["workflow_run_id"]
                                fits(page,cap["id"],width)
                                page.get_by_role("link",name="← All evidence",exact=True).click()
                                expect(search).to_be_visible()
                        if name in ("Overview","Architecture","Performance","Reliability","Evidence & Docs"):
                            page.screenshot(path=str(out/f"{width}-{name.lower().replace(' ','-')}.png"),full_page=True)
                    for old,new in (("pipelines","Data Pipelines"),("developer-hub","Evidence & Docs")):
                        page.goto(url+"#"+old)
                        expect(page.locator("h1")).to_have_text(new)
                    assert not errors,errors
                    page.close()
                page=browser.new_page()
                page.route("**/data/distribution.json",lambda route: route.fulfill(
                    status=200,content_type="application/json",body=json.dumps({
                        "schema_version":1,"repository":"https://github.com/example/nexus-public",
                        "original_workflow_links":False})))
                page.goto(url+"#evidence-docs/control_acceptance")
                expect(page.get_by_role("heading",name="Bounded control-plane recovery & audited execution",exact=True)).to_be_visible()
                expect(page.locator("header a")).to_have_attribute("href","https://github.com/example/nexus-public")
                expect(page.get_by_role("link",name="Original run",exact=True)).to_have_count(0)
                expect(page.get_by_role("link",name="Archived evidence",exact=True)).to_be_visible()
                page.close()
                for mode in ("missing","invalid"):
                    page=browser.new_page()
                    page.route("**/data/snapshot.json",lambda route: route.fulfill(
                        status=404 if mode=="missing" else 200,
                        content_type="application/json",body="{}"))
                    page.goto(url)
                    expect(page.get_by_role("heading",name="Evidence unavailable")).to_be_visible()
                    expect(page.get_by_role("button",name="Retry")).to_be_visible()
                    expect(page.get_by_text("Verified engineering outcomes")).to_have_count(0)
                    page.close()
                browser.close()
        finally:
            server.shutdown()
            thread.join()
    print(f"PORTAL_BROWSER_CHECKS_PASSED: 8 routes x 2 viewports; {len(CAPS)} evidence details, archives, legacy links and failure states")

if __name__=="__main__":
    check()
