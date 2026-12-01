"""Browser-level checks for the shipped static console; no remote dependency at runtime."""
from functools import partial
import json
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

from playwright.sync_api import sync_playwright, expect

ROOT=Path(__file__).resolve().parents[1]
REPO=json.loads((ROOT/"frontend/data/distribution.json").read_text())["repository"]
PAGES={
    "Overview":"Verified engineering outcomes",
    "Architecture":"Execution and data planes",
    "Pipelines":"Integrated Airflow reliability gate",
    "Data Platform":"Apache Iceberg lakehouse",
    "Performance":"Warehouse query performance",
    "Reliability":"Integrated Airflow reliability gate",
    "Developer Hub":"Runbooks and source",
}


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
                    expect(page.locator("#nav a")).to_have_count(7)
                    expect(page.locator("header a")).to_have_attribute("href",REPO)
                    for name,heading in PAGES.items():
                        page.locator("#nav").get_by_role("link",name=name,exact=True).click()
                        expect(page.locator("h1")).to_have_text(name)
                        expect(page.get_by_role("heading",name=heading,exact=True)).to_be_visible()
                        expect(page.locator("#nav a[aria-current=page]")).to_have_text(name)
                        overflow=page.evaluate("""() => {
                            if(document.documentElement.scrollWidth <= innerWidth + 1) return [];
                            return Array.from(document.querySelectorAll('body *')).filter(e => {
                                const rect=e.getBoundingClientRect();
                                return rect.right > innerWidth + 1 && !e.closest('.tablewrap,nav');
                            }).slice(0,12).map(e=>({tag:e.tagName,cls:e.className,text:e.textContent.slice(0,100),
                                right:e.getBoundingClientRect().right}));
                        }""")
                        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth + 1"), (
                            f"page overflow {width} {name}: {overflow}")
                        if name in ("Architecture","Data Platform","Reliability"):
                            expect(page.get_by_role("heading",name="Trino federation and semantic parity",exact=True)).to_be_visible()
                            expect(page.get_by_role("heading",name="Direct object-store lakehouse",exact=True)).to_be_visible()
                        if name in ("Performance","Data Platform","Reliability"):
                            expect(page.get_by_role("heading",name="Iceberg maintenance and conflict recovery",exact=True)).to_be_visible()
                        if name in ("Data Platform","Developer Hub"):
                            catalog=page.get_by_role("heading",name="Evidence-backed dataset catalog",exact=True)
                            if catalog.count():
                                expect(catalog).to_be_visible()
                                assert page.evaluate("""() => [...document.querySelectorAll('.panel .tablewrap')].every(
                                    e => e.getBoundingClientRect().right <= innerWidth + 1)"""), "table wrapper overflow"
                        assert "undefined" not in page.locator("#content").inner_text(),name
                        if name in ("Pipelines","Reliability","Data Platform"):
                            expect(page.get_by_role("heading",name="Flink event-time and late data",exact=True)).to_be_visible()
                            expect(page.get_by_role("heading",name="Flink checkpoint and keyed-state recovery",exact=True)).to_be_visible()
                            expect(page.get_by_role("heading",name="Flink KafkaSource offset replay",exact=True)).to_be_visible()
                        if name in ("Overview","Pipelines"):
                            search=page.get_by_role("searchbox",name="Search evidence")
                            expect(search).to_be_visible()
                            mode=page.get_by_role("combobox",name="Evidence mode")
                            expect(page.get_by_text("26 of 26 verified capability groups",exact=True)).to_be_visible()
                            search.fill("S3 conditional")
                            expect(page.get_by_text("1 of 26 verified capability groups",exact=True)).to_be_visible()
                            search.fill("Direct S3 lakehouse")
                            expect(page.get_by_text("1 of 26 verified capability groups",exact=True)).to_be_visible()
                            search.fill("Trino federation")
                            expect(page.get_by_text("1 of 26 verified capability groups",exact=True)).to_be_visible()
                            search.fill("no-such-evidence")
                            expect(page.get_by_text("No matching evidence.",exact=True)).to_be_visible()
                            search.fill("")
                            mode.select_option("synthetic_cdc")
                            expect(page.get_by_text("1 of 26 verified capability groups",exact=True)).to_be_visible()
                            mode.select_option("synthetic_lakehouse_maintenance")
                            expect(page.get_by_text("1 of 26 verified capability groups",exact=True)).to_be_visible()
                            mode.select_option("synthetic_flink_event_time")
                            expect(page.get_by_text("1 of 26 verified capability groups",exact=True)).to_be_visible()
                            mode.select_option("synthetic_flink_recovery")
                            expect(page.get_by_text("1 of 26 verified capability groups",exact=True)).to_be_visible()
                            mode.select_option("synthetic_flink_kafka")
                            expect(page.get_by_text("1 of 26 verified capability groups",exact=True)).to_be_visible()
                            mode.select_option("synthetic_terraform_lifecycle")
                            expect(page.get_by_text("1 of 26 verified capability groups",exact=True)).to_be_visible()
                            mode.select_option("synthetic_partition_recovery")
                            expect(page.get_by_text("1 of 26 verified capability groups",exact=True)).to_be_visible()
                            mode.select_option("synthetic_targeted_compaction")
                            expect(page.get_by_text("1 of 26 verified capability groups",exact=True)).to_be_visible()
                            mode.select_option("synthetic_snapshot_recovery")
                            expect(page.get_by_text("1 of 26 verified capability groups",exact=True)).to_be_visible()
                            mode.select_option("synthetic_evidence_api")
                            expect(page.get_by_text("1 of 26 verified capability groups",exact=True)).to_be_visible()
                            mode.select_option("synthetic_source_adapters")
                            expect(page.get_by_text("1 of 26 verified capability groups",exact=True)).to_be_visible()
                            mode.select_option("synthetic_api_container")
                            expect(page.get_by_text("1 of 26 verified capability groups",exact=True)).to_be_visible()
                            mode.select_option("synthetic_control_acceptance")
                            expect(page.get_by_text("1 of 26 verified capability groups",exact=True)).to_be_visible()
                            mode.select_option("all")
                            archive=page.get_by_role("link",name="Archived evidence",exact=True).first
                            expect(archive).to_be_visible()
                            href=archive.get_attribute("href")
                            response=page.request.get(url+href)
                            assert response.ok,href
                            receipt=response.json()
                            assert receipt["workflow"]["conclusion"]=="success"
                            assert receipt["report"]["workflow_run_id"]==receipt["workflow"]["id"]
                        if name in ("Overview","Architecture","Reliability"):
                            page.screenshot(path=str(out/f"{width}-{name.lower()}.png"),full_page=True)
                    assert not errors,errors
                    page.close()
                # Simulate the exported public distribution without old workflow links.
                page=browser.new_page()
                page.route("**/data/distribution.json",lambda route: route.fulfill(
                    status=200,content_type="application/json",body=json.dumps({
                        "schema_version":1,"repository":"https://github.com/example/nexus-public",
                        "original_workflow_links":False})))
                page.goto(url)
                expect(page.get_by_role("heading",name="Verified engineering outcomes",exact=True)).to_be_visible()
                expect(page.locator("header a")).to_have_attribute("href","https://github.com/example/nexus-public")
                expect(page.get_by_role("link",name="Original run",exact=True)).to_have_count(0)
                expect(page.get_by_role("link",name="Archived evidence",exact=True).first).to_be_visible()
                page.close()
                for mode in ("missing","invalid"):
                    page=browser.new_page()
                    page.route("**/data/snapshot.json",lambda route: route.fulfill(
                        status=404 if mode=="missing" else 200,
                        content_type="application/json",body="{}"))
                    page.goto(url)
                    expect(page.get_by_role("heading",name="Evidence unavailable")).to_be_visible()
                    expect(page.get_by_text("Verified engineering outcomes")).to_have_count(0)
                    page.close()
                browser.close()
        finally:
            server.shutdown()
            thread.join()
    print("PORTAL_BROWSER_CHECKS_PASSED: 7 routes x 2 viewports; missing and invalid evidence")


if __name__=="__main__":
    check()
