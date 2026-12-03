"""Compare repeated non-global scope clauses in rendered pages, not raw JSON."""
import argparse
from collections import Counter
from functools import partial
from http.server import SimpleHTTPRequestHandler,ThreadingHTTPServer
import json
from pathlib import Path
import re
import subprocess
import tempfile
from threading import Thread

from playwright.sync_api import sync_playwright

ROOT=Path(__file__).resolve().parents[1]
PATTERNS={
    "production":r"\b(?:not\s+(?:a\s+)?production|no\s+production|production\s+(?:SLA|throughput|latency|uptime|availability|recovery[- ]time|exactly[- ]once))\b",
    "live":r"\b(?:not\s+(?:a\s+)?live|not\s+real[- ]time|no\s+live)\b",
    "exactly_once":r"\b(?:no\s+(?:general\s+|distributed\s+|end[- ]to[- ]end\s+)?exactly[- ]once|exactly[- ]once\s+(?:claim|guarantee))\b",
    "sla":r"\bno\s+(?:production\s+)?SLA\b"
}
PAGES=("overview","architecture","data-pipelines","data-platform","performance","reliability","platform-engineering","evidence-docs")

def count(browser,frontend):
    handler=partial(SimpleHTTPRequestHandler,directory=str(frontend))
    s=json.loads((frontend/"data/snapshot.json").read_text())
    routes=list(PAGES)+["evidence-docs/"+x["id"] for x in s["release_index"]["capabilities"]]
    totals={"visible":Counter(),"expanded":Counter()}
    with ThreadingHTTPServer(("127.0.0.1",0),handler) as server:
        thread=Thread(target=server.serve_forever,daemon=True)
        thread.start()
        page=browser.new_page()
        try:
            for route in routes:
                page.goto(f"http://127.0.0.1:{server.server_port}/#{route}")
                page.wait_for_function("typeof snapshot !== 'undefined' && snapshot !== null && document.querySelector('#content h1')")
                if route.startswith("evidence-docs/"):
                    cap=next(x for x in s["release_index"]["capabilities"] if x["id"]==route.split("/")[-1])
                    page.get_by_role("heading",name=cap["name"],exact=True).wait_for()
                else:
                    page.wait_for_function("(route)=>document.getElementById('crumb').textContent.toLowerCase().replace(' & ',' ').replaceAll(' ','-')===route",arg=route)
                for mode in totals:
                    if mode=="expanded":
                        page.evaluate("document.querySelectorAll('#content details').forEach(d=>{if(!d.querySelector(':scope > pre'))d.open=true})")
                    body=page.evaluate("""() => {
                        document.querySelectorAll('#content pre,#boundaries').forEach(e=>e.hidden=true);
                        return document.getElementById('content').innerText;
                    }""")
                    for k,pattern in PATTERNS.items():
                        totals[mode][k]+=len(re.findall(pattern,body,re.I))
        finally:
            page.close()
            server.shutdown()
            thread.join()
    return {k:dict(v) for k,v in totals.items()}

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--baseline",required=True)
    a=p.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        base=Path(tmp)
        # Archive only the checked baseline frontend. No experiment reruns.
        archive=subprocess.check_output(["git","-C",str(ROOT),"archive",a.baseline,"frontend"])
        import io,tarfile
        with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
            tar.extractall(base,filter="data")
        with sync_playwright() as play:
            browser=play.chromium.launch(headless=True)
            before=count(browser,base/"frontend")
            after=count(browser,ROOT/"frontend")
            browser.close()
    results={}
    for mode in before:
        b=sum(before[mode].values());c=sum(after[mode].values())
        results[mode]={"before":before[mode],"after":after[mode],"before_total":b,"after_total":c,"reduction_percent":round((b-c)*100/b,2) if b else None}
    output={"baseline":a.baseline,"patterns":PATTERNS,"exclusions":"Global Boundaries, footer and raw report pre blocks; same routes before/after.", "results":results}
    out=ROOT/"data/portal_quality";out.mkdir(parents=True,exist_ok=True)
    (out/"scope-audit.json").write_text(json.dumps(output,indent=2)+"\n")
    print("SCOPE_AUDIT "+json.dumps(output,sort_keys=True))
    expanded=results["expanded"]["reduction_percent"]
    if expanded is None or expanded<70:
        raise SystemExit("Expanded scope reduction below 70%")
if __name__=="__main__":
    main()
