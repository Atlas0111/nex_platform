"""Verify eight portfolio routes, progressive disclosure and every evidence detail."""
from datetime import datetime, timezone
from functools import partial
import json
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.parse import urljoin

from playwright.sync_api import sync_playwright, expect

ROOT=Path(__file__).resolve().parents[1]
SNAP=json.loads((ROOT/"frontend/data/snapshot.json").read_text())
REPO=json.loads((ROOT/"frontend/data/distribution.json").read_text())["repository"]
CAPS=SNAP["release_index"]["capabilities"]
SUPPLEMENTAL=json.loads((ROOT/"frontend/data/supplemental/index.json").read_text())["entries"]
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

def check_disclosure_and_copy(page):
    # Fixtures are temporary DOM nodes, never persisted as evidence.
    results=page.evaluate("""() => {
      const cases = [
        [['a','Passed'],['b','Passed']],
        [['a','Passed'],['b','Failed']],
        [['a','Passed'],['b','Unknown']],
        [['a','Failed']],
        []
      ];
      return cases.map(rows => {
        const node=table(['Validation','Result'],rows);
        return {tag:node.tagName,open:node.open===true,summary:node.querySelector('summary')?.textContent||''};
      });
    }""")
    assert [r["open"] for r in results]==[False,True,True,True,False],results
    assert results[0]["summary"]=="2/2 passed · Validation"
    assert results[1]["summary"]=="1/2 passed · Validation"
    assert results[4]["tag"]=="DIV"
    page.context.grant_permissions(["clipboard-read","clipboard-write"])
    expected="a"*64
    page.evaluate("""value => {const host=document.createElement('div');host.id='copy-fixture';host.append(shortId(value));document.getElementById('content').prepend(host);}""",expected)
    copy=page.locator("#copy-fixture button")
    copy.focus()
    expect(copy).to_be_focused()
    copy.press("Enter")
    expect(copy).to_have_text("Copied")
    assert page.evaluate("navigator.clipboard.readText()")==expected
    copy.press("Space")
    assert page.evaluate("navigator.clipboard.readText()")==expected
    page.locator("#copy-fixture").evaluate("(node)=>node.remove()")

def contrast(a,b):
    def luminance(value):
        rgb=[int(value[i:i+2],16)/255 for i in (1,3,5)]
        linear=[v/12.92 if v<=0.04045 else ((v+0.055)/1.055)**2.4 for v in rgb]
        return sum(v*w for v,w in zip(linear,(0.2126,0.7152,0.0722)))
    light,dark=sorted((luminance(a),luminance(b)),reverse=True)
    return (light+0.05)/(dark+0.05)

def check_diagram_accessibility(page):
    assert page.locator("svg.diagram").count()>0
    for node in page.locator("svg.diagram").all():
        assert node.get_attribute("aria-label")
        assert node.locator("title").first.text_content()
    colors=page.evaluate("""() => {
      const style=getComputedStyle(document.documentElement);
      return ['--ink','--muted','--accent'].map(k=>style.getPropertyValue(k).trim());
    }""")
    for fg in colors:
        for bg in ("#182b39","#101a25"):
            assert contrast(fg,bg)>=4.5,(fg,bg,contrast(fg,bg))
    assert contrast("#7995aa","#101a25")>=3
    assert contrast("#70dfcd","#101a25")>=3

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
                    expect(page.locator("#nav a[aria-current=page]")).to_have_text("Overview")
                    check_disclosure_and_copy(page)
                    for name,heading in PAGES.items():
                        page.locator("#nav").get_by_role("link",name=name,exact=True).click()
                        expect(page.locator("h1")).to_have_text(name)
                        expect(page.get_by_role("heading",name=heading,exact=True)).to_be_visible()
                        expect(page.locator("#nav a[aria-current=page]")).to_have_text(name)
                        fits(page,name,width)
                        assert not errors,(name,errors)
                        assert page.title()==name+" | NEXUS"
                        assert page.locator("details.experiment[open]").count()==0
                        if name=="Overview":
                            expect(page.get_by_text("Engineering stack",exact=True)).to_be_visible()
                            warehouse=next(e for e in SUPPLEMENTAL if e["kind"]=="warehouse")
                            if warehouse["status"]=="passed":
                                report=json.loads((ROOT/"frontend/data/supplemental/warehouse/report.json").read_text())
                                expect(page.locator(".overview-kpis .kpi").filter(has_text="Historical rows benchmarked").locator("strong")).to_have_text(f'{report["scales"][-1]["fact_rows"]:,}')
                            expect(page.locator("#evidence-search")).to_have_count(0)
                            expect(page.get_by_role("heading",name="Start here",exact=True)).to_be_visible()
                            expect(page.locator(".case-card")).to_have_count(3)
                            expect(page.get_by_role("heading",name="Boundaries",exact=True)).to_have_count(1)
                            expect(page.get_by_text("OLAP median query ratio",exact=True)).to_have_count(0)
                            expected_date=datetime.fromisoformat(SNAP["last_completed_run"].replace("Z","+00:00")).astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
                            expect(page.get_by_text("Last archived execution: "+expected_date,exact=True)).to_be_visible()
                            expect(page.get_by_role("link",name="GitHub profile",exact=True)).to_have_count(0)
                            expect(page.get_by_text("Data Engineer / Analytics Engineer",exact=False)).to_have_count(0)
                        if name=="Architecture":
                            expect(page.get_by_role("img",name="Historical data flow and independent engine checks")).to_be_visible()
                            check_diagram_accessibility(page)
                            for plane in ("Data plane","Control plane","Evidence plane"):
                                expect(page.get_by_role("heading",name=plane,exact=True)).to_be_visible()
                        if name=="Data Platform":
                            summary=page.get_by_role("heading",name="Verified storage and modeling outcomes",exact=True)
                            expect(summary).to_be_visible()
                            expect(page.get_by_text("Iceberg active files",exact=True).first).to_be_visible()
                        if name=="Performance":
                            bars=6
                            for kind in ("warehouse","spark","capacity"):
                                entry=next(e for e in SUPPLEMENTAL if e["kind"]==kind)
                                card=page.locator("#supplemental-"+kind)
                                expect(card).to_be_visible()
                                if entry["status"]=="planned":
                                    expect(card.get_by_text("Planned · awaiting reviewed execution evidence.",exact=True)).to_be_visible()
                                    expect(card.locator("img")).to_have_count(0)
                                else:
                                    expect(card.get_by_role("link",name="Execution report")).to_be_visible()
                                    detail=card.locator("details.measurement-details")
                                    expect(detail).to_have_count(1)
                                    assert detail.get_attribute("open") is None
                                    report=json.loads((ROOT/"frontend/data/supplemental"/kind/"report.json").read_text())
                                    if kind=="warehouse":
                                        bars+=6
                                        expect(card.get_by_role("heading",name="Warm mark-cache latency",exact=True)).to_be_visible()
                                        expect(card.get_by_role("heading",name="Warm mark-cache bytes read",exact=True)).to_be_visible()
                                        value=report["scales"][-1]["strategies"]["fact_scan"]["warm_mark"]["median"]["query_duration_ms"]
                                        expect(card.get_by_text(f"{value:,} ms",exact=True)).to_be_visible()
                                    elif kind=="spark":
                                        bars+=3
                                        expect(card.get_by_role("heading",name="Shuffle read comparison",exact=True)).to_be_visible()
                                        value=report["strategies"]["broadcast"]["execution"]["totals"]["shuffle_read_bytes"]
                                        expect(card.get_by_text(f"{value:,} B",exact=True)).to_be_visible()
                                    else:
                                        expect(card.get_by_text("1,000× modeled scenario",exact=True)).to_be_visible()
                                    detail.locator(":scope > summary").click()
                                    expect(detail.locator("table").first).to_be_visible()
                                    fits(page,name,width)
                                    detail.locator(":scope > summary").click()
                            expect(page.get_by_role("heading",name="Equivalent ClickHouse aggregation",exact=True)).to_be_visible()
                            expect(page.locator(".comparison-bar")).to_have_count(bars)
                        if name=="Reliability":
                            expect(page.get_by_role("heading",name="Worker recovery sequence",exact=True)).to_be_visible()
                            expect(page.locator(".story-timeline")).to_have_count(4)
                            expect(page.get_by_role("heading",name="Failure stories",exact=True)).to_be_visible()
                            expect(page.locator(".story-case")).to_have_count(2)
                            expect(page.locator(".story-case").first.get_by_role("link",name="Archived evidence")).to_have_attribute("href","/data/evidence/"+str(SNAP["cdc_downstream_runs"][-1]["workflow_run_id"])+".json")
                            detail=page.locator("details.experiment").filter(has_text="Bounded control plane and audited execution")
                            detail.locator(":scope > summary > span").first.click()
                            expect(detail.get_by_text("Retried tasks",exact=True)).to_be_visible()
                            expect(detail.locator(".kpi").filter(has_text="Retried tasks").locator("strong")).to_have_text("1")
                            checks=detail.locator("details.check-details").first
                            expect(checks).to_be_attached()
                            assert detail.locator("details.check-details[open]").count()==0
                            expect(checks.locator(":scope > summary")).to_have_text("3/3 passed · Joint validation")
                            checks.locator(":scope > summary").click()
                            expect(checks).to_have_attribute("open","")
                            checks.locator(":scope > summary").click()
                            fits(page,name,width)
                            detail.locator(":scope > summary > span").first.click()
                        if name in ("Data Pipelines","Data Platform","Performance","Platform Engineering"):
                            expect(page.locator("details.experiment").first).to_be_attached(timeout=5000)
                            assert not errors,(name,errors)
                            detail=page.locator("details.experiment").first
                            detail.locator(":scope > summary > span").first.click()
                            expect(detail).to_have_attribute("open","")
                            fits(page,name,width)
                            detail.locator(":scope > summary > span").first.click()
                        if name=="Data Platform":
                            for section,diagram in (("warehouseEvidence","dbt model lineage"),("icebergEvidence","Iceberg snapshot commit tree")):
                                page.locator(f".section-links a[href='#data-platform/{section}']").click()
                                target=page.locator(f"#case-{section}")
                                expect(target).to_have_attribute("open","")
                                expect(target.get_by_role("img",name=diagram)).to_be_visible()
                                if section=="icebergEvidence":
                                    assert target.locator(".copy-id").count()>0
                                fits(page,name,width)
                            page.locator("#nav").get_by_role("link",name=name,exact=True).click()
                        if name=="Data Pipelines":
                            card=page.locator("#supplemental-orchestration")
                            expect(card).to_be_visible()
                            entry=next(e for e in SUPPLEMENTAL if e["kind"]=="orchestration")
                            if entry["status"]=="planned":
                                expect(card.get_by_text("Planned · awaiting reviewed execution evidence.",exact=True)).to_be_visible()
                                expect(card.locator("img")).to_have_count(0)
                            else:
                                expect(card.locator("img")).to_have_count(3)
                            page.locator(".section-links a[href='#data-pipelines/flinkEventTimeEvidence']").click()
                            expect(page.locator("#case-flinkEventTimeEvidence")).to_have_attribute("open","")
                            expect(page.get_by_text("Expired event",exact=True)).to_be_visible()
                            page.locator("#nav").get_by_role("link",name=name,exact=True).click()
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
                                expect(page.locator("details.scope-limits")).to_have_count(1)
                                assert page.locator("details.scope-limits[open]").count()==0
                                assert set(page.locator(".scope-tag").all_text_contents())<={"Historical","Synthetic","Single-host","Bounded","Modeled"}
                                archive=page.get_by_role("link",name="Archived evidence",exact=True)
                                expect(archive).to_be_visible()
                                href=archive.get_attribute("href")
                                response=page.request.get(urljoin(url,href))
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
                # Verify the actual response body and JS-disabled navigation.
                static=browser.new_page(java_script_enabled=False)
                for name,heading in PAGES.items():
                    route="" if name=="Overview" else name.lower().replace(" & "," ").replace(" ","-")+"/"
                    response=static.goto(url+route)
                    assert response.ok,(name,response.status)
                    assert heading in response.text(),name
                    expect(static.get_by_role("heading",name=heading,exact=True)).to_be_visible()
                    assert static.title()==name+" | NEXUS"
                    assert static.locator('meta[property="og:title"]').get_attribute("content")==static.title()
                    assert static.locator('meta[name="description"]').get_attribute("content")
                    expect(static.locator("#nav a")).to_have_count(8)
                static.close()
                for width in (320,768):
                    page=browser.new_page(viewport={"width":width,"height":900})
                    for route in ("overview","architecture","data-pipelines/flinkEventTimeEvidence","data-platform/icebergEvidence","reliability"):
                        page.goto(url+"#"+route)
                        expect(page.locator("#nav a")).to_have_count(8)
                        expect(page.locator("#content section").first).to_be_visible()
                        expect(page.locator("#nav a[aria-current=page]")).to_be_visible()
                        fits(page,route,width)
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
