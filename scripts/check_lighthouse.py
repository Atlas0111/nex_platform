"""Run a pinned Lighthouse audit against the locally served static overview."""
import json
import os
from functools import partial
from http.server import SimpleHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
import subprocess
from threading import Thread

ROOT=Path(__file__).resolve().parents[1]

def main():
    out=ROOT/"data"/"portal_quality"
    out.mkdir(parents=True,exist_ok=True)
    report=out/"lighthouse.json"
    handler=partial(SimpleHTTPRequestHandler,directory=str(ROOT/"frontend"))
    with ThreadingHTTPServer(("127.0.0.1",0),handler) as server:
        thread=Thread(target=server.serve_forever,daemon=True)
        thread.start()
        try:
            subprocess.run(["npx","--yes","lighthouse@12.2.1",f"http://127.0.0.1:{server.server_port}/",
                            "--chrome-flags=--headless --no-sandbox --disable-dev-shm-usage",
                            "--only-categories=performance,accessibility,seo","--output=json",
                            f"--output-path={report}","--quiet"],check=True,timeout=180)
        finally:
            server.shutdown()
            thread.join()
    data=json.loads(report.read_text())
    result={"lighthouse_version":data["lighthouseVersion"],"fetch_time":data["fetchTime"],
            "scores":{k:data["categories"][k]["score"]*100 for k in ("performance","accessibility","seo")}}
    (out/"lighthouse-summary.json").write_text(json.dumps(result,indent=2)+"\n")
    print("LIGHTHOUSE_RESULT "+json.dumps(result,sort_keys=True))

if __name__=="__main__":
    main()
