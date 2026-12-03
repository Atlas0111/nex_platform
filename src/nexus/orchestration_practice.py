"""Real Airflow scheduling, backfill, task clear and browser captures."""
import argparse
from datetime import datetime
import hashlib
import io
import re
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import time
from urllib.parse import urlencode
from uuid import uuid4
from zipfile import ZipFile, ZipInfo, ZIP_STORED

from nexus.ingestion import archive_name, atomic_json, utc_now

DAILY="nexus_practice_daily"
FAULTS="nexus_practice_faults"
DAYS=("2025-01-02","2025-01-03")

def stable_fixture_fetch(symbol, day, rows):
    """Byte-identical fixture archives independent of process time and host timezone."""
    name=archive_name(symbol,day)
    member=ZipInfo(name.removesuffix(".zip")+".csv",(2025,1,1,0,0,0))
    member.compress_type=ZIP_STORED
    member.create_system=3
    member.external_attr=0o100644 << 16
    buf=io.BytesIO()
    with ZipFile(buf,"w") as z:
        z.writestr(member,rows.encode("utf-8"))
    raw=buf.getvalue()
    checksum=hashlib.sha256(raw).hexdigest()
    def fetch(url,limit):
        data=f"{checksum}  {name}\n".encode() if url.endswith(".CHECKSUM") else raw
        if len(data)>limit:
            raise ValueError("fixture exceeds byte budget")
        return data
    return fetch

def sha_file(path):
    with Path(path).open("rb") as f:
        return hashlib.file_digest(f,"sha256").hexdigest()

def canonical_digest(path):
    import pyarrow.parquet as pq
    columns=[x for x in pq.ParquetFile(path).schema_arrow.names if x not in ("ingested_at","run_id")]
    digest=hashlib.sha256()
    count=0
    for batch in pq.ParquetFile(path).iter_batches(batch_size=25000,columns=columns):
        for row in batch.to_pylist():
            digest.update((json.dumps(row,default=str,sort_keys=True,separators=(",",":"))+"\n").encode())
            count+=1
    return count,digest.hexdigest()

def require(ok,msg):
    if not ok:
        raise ValueError(msg)

def cli(*args):
    subprocess.run(["airflow",*args],check=True,timeout=900)

def runs(dag):
    from airflow.models import DagRun
    from airflow.utils.session import create_session
    with create_session() as session:
        records=DagRun.find(dag_id=dag,session=session)
        return {r.run_id:{"state":r.state,"logical_date":r.execution_date.isoformat(),
                 "tasks":{t.task_id:{"state":t.state,"try_number":t.try_number,
                 "started_at":t.start_date.isoformat() if t.start_date else None,
                 "ended_at":t.end_date.isoformat() if t.end_date else None}
                 for t in r.get_task_instances(session=session)}} for r in records}

def wait_for(dag,run_id,expected,timeout=360):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        r=runs(dag).get(run_id)
        if r and r["state"] in ("success","failed"):
            require(r["state"]==expected,"unexpected DagRun state: "+str(r))
            return r
        time.sleep(2)
    raise TimeoutError("DagRun did not finish: "+run_id+"; last observed state: "+str(runs(dag).get(run_id)))

def published(root,namespace):
    return {p.stem:{"sha256":sha_file(p),"record":json.loads(p.read_text())}
            for p in sorted((root/"published"/namespace).glob("*.json"))}

def attempts(root,run_id):
    return json.loads((root/"attempts"/(hashlib.sha256(run_id.encode()).hexdigest()+".json")).read_text())

def gantt_pixels(image, left, centers):
    """Detect real success/failure task bars in the captured chart, outside the grid and legend."""
    image=image.convert("RGB")
    px=image.load()
    width,height=image.size
    left=max(0,round(left))
    right=width
    require_rows=len(centers)==3 and centers[0]<centers[1]<centers[2]
    if not require_rows or left>=right:
        return None
    margin=max(3,min(7,int(min(b-a for a,b in zip(centers,centers[1:]))/2)-1))
    def segments(y, color):
        runs=[]
        for x in range(left,right):
            count=0
            for yy in range(max(0,round(y)-margin),min(height,round(y)+margin+1)):
                r,g,b=px[x,yy]
                if color=="success":
                    match=g>=60 and g>r+35 and g>b+35
                else:
                    match=r>=150 and r>g+65 and r>b+65
                count+=bool(match)
            if count>=3:
                if runs and runs[-1][1]==x-1:
                    runs[-1][1]=x
                else:
                    runs.append([x,x])
        return [run for run in runs if run[1]-run[0]+1>=3]
    result=[{"success":segments(y,"success"),"failed":segments(y,"failed")} for y in centers]
    if all(r["success"] for r in result) and len(result[1]["failed"])>=2:
        return result
    return None


def capture_ui(out,username,password,run_id):
    from playwright.sync_api import sync_playwright,expect
    base="http://127.0.0.1:8080"
    with sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page(viewport={"width":1440,"height":900},device_scale_factor=1,color_scheme="light")
        deadline=time.monotonic()+90
        while True:
            try:
                page.goto(base+"/login/",timeout=5000)
                page.locator('input[name="username"]').wait_for(timeout=5000)
                break
            except Exception:
                if time.monotonic()>deadline:
                    raise
                time.sleep(2)
        page.locator('input[name="username"]').fill(username)
        page.locator('input[name="password"]').fill(password)
        page.locator('input[type="submit"],button[type="submit"]').first.click()
        page.wait_for_url(lambda url:"/login" not in url)
        screenshots=[]
        diagnostic=out.parent/"orchestration-ui-diagnostic"
        responses=[]
        page.on("response",lambda r: responses.append({"url":r.url,"status":r.status})
                if "/api/v1/dags/" in r.url else None)
        for tab,name in (("graph","graph"),("gantt","gantt"),("logs","task-log")):
            try:
                params={"dag_run_id":run_id,"tab":tab}
                if tab=="logs":
                    params["task_id"]="quality_gate"
                response=page.goto(base+"/dags/"+FAULTS+"/grid?"+urlencode(params))
                require(response and response.ok,"Airflow UI response")
                selected=page.get_by_role("tab",name={"graph":"Graph","gantt":"Gantt","logs":"Logs"}[tab],exact=True)
                expect(selected).to_have_attribute("aria-selected","true",timeout=30000)
                expect(page.get_by_text(run_id,exact=True).first).to_be_visible(timeout=30000)
                panel_id=selected.get_attribute("aria-controls")
                require(panel_id,"Airflow tab does not identify its panel")
                panel=page.locator('[id="'+panel_id+'"]')
                expect(panel).to_be_visible(timeout=30000)
                if tab=="logs":
                    attempt=panel.get_by_test_id("log-attempt-select-button-3")
                    expect(attempt).to_be_visible(timeout=30000)
                    attempt.click()
                    marker=panel.get_by_text("NEXUS candidate validated",exact=False).first
                    expect(marker).to_be_visible(timeout=30000)
                    marker.scroll_into_view_if_needed()
                elif tab=="graph":
                    for task in ("prepare","quality_gate","publish_partition"):
                        expect(panel.get_by_text(task,exact=True).first).to_be_visible(timeout=30000)
                else:
                    # The Gantt chart is visibly rendered outside role=tabpanel
                    # in the actual 2.11 UI. Validate pixels against visible task
                    # labels and time-axis geometry, not internal DOM hierarchy.
                    from PIL import Image
                    deadline=time.monotonic()+45
                    validated_png=None
                    last={}
                    while time.monotonic()<deadline:
                        labels=[]
                        for task in ("prepare","quality_gate","publish_partition"):
                            boxes=[x.bounding_box(timeout=2000) for x in page.get_by_text(task,exact=True).all() if x.is_visible()]
                            boxes=[b for b in boxes if b and b["width"]>0 and b["height"]>0]
                            if boxes:
                                labels.append(min(boxes,key=lambda b:b["x"]))
                        ticks=[]
                        for tick in page.get_by_text(re.compile(r"^\s*\d{1,2}:\d{2}:\d{2}\s+UTC\s*$")).all():
                            if tick.is_visible():
                                box=tick.bounding_box(timeout=2000)
                                if box and box["width"]>0 and box["height"]>0:
                                    ticks.append(box)
                        if len(labels)==3 and len(ticks)>=2:
                            centers=[b["y"]+b["height"]/2 for b in labels]
                            ticks=[b for b in ticks if b["y"]<centers[0] and b["x"]>max(x["x"]+x["width"] for x in labels)]
                            if len(ticks)>=2:
                                left=min(b["x"] for b in ticks)
                                png=page.screenshot(animations="disabled")
                                result=gantt_pixels(Image.open(io.BytesIO(png)),left,centers)
                                last={"axis_ticks":len(ticks),"chart_left":left,"row_centers":centers,"segments":result}
                                if result and any(x["status"]==200 and
                                    "/dagRuns/"+run_id+"/taskInstances/quality_gate/tries" in x["url"] for x in responses):
                                    validated_png=png
                                    break
                        if not last:
                            last={"labels":labels,"ticks":ticks}
                        time.sleep(0.5)
                    require(validated_png is not None,"Gantt chart pixel validation: "+json.dumps(last,sort_keys=True))
                    print("NEXUS GANTT RENDERED",json.dumps(last,sort_keys=True),flush=True)
                require("login" not in page.url,"unexpected login page")
                file=out/(name+".png")
                if tab=="gantt":
                    file.write_bytes(validated_png)
                else:
                    page.screenshot(path=str(file),animations="disabled")
                screenshots.append({"name":name,"file":file.name,"sha256":sha_file(file),"bytes":file.stat().st_size,
                                    "dag_id":FAULTS,"dag_run_id":run_id,"tab":tab,"captured_at":utc_now()})
                print("NEXUS SCREENSHOT_CAPTURED",name,sha_file(file),flush=True)
            except Exception:
                # Only diagnostics, never a public evidence artifact. No page HTML,
                # cookies, request headers, storage state, or credentials.
                diagnostic.mkdir(parents=True,exist_ok=True)
                if "/dags/"+FAULTS+"/grid" in page.url:
                    page.screenshot(path=str(diagnostic/(name+".png")),animations="disabled")
                    details=page.evaluate("""() => Array.from(document.querySelectorAll('[role="tabpanel"], [id*="tabpanel"]')).map(p=>{
                        const b=p.getBoundingClientRect();
                        return {id:p.id,hidden:p.hidden,width:b.width,height:b.height,
                          text:p.innerText.slice(0,1200),
                          positioned:Array.from(p.querySelectorAll('*')).filter(e=>getComputedStyle(e).position==='absolute').slice(0,40).map(e=>{
                            const s=getComputedStyle(e),r=e.getBoundingClientRect();
                            return {tag:e.tagName,display:s.display,cursor:s.cursor,width:r.width,height:r.height,top:r.top,children:e.children.length};
                          })};
                    })""")
                    atomic_json(diagnostic/"details.json",{"tab":tab,"url":page.url,"panels":details,"visible_text":page.locator("body").inner_text()[:12000],"responses":responses[-80:]})
                raise
        browser.close()
    return screenshots

def run(root,out):
    root=root.resolve()
    out=out.resolve()
    root.mkdir(parents=True,exist_ok=False)
    out.mkdir(parents=True,exist_ok=True)
    os.environ["NEXUS_ORCHESTRATION_ROOT"]=str(root)
    # Restrict scheduler discovery to this lab, before importing Airflow settings.
    dagdir=root/"dags"
    dagdir.mkdir()
    shutil.copyfile(Path(__file__).resolve().parents[2]/"orchestration/dags/orchestration_practice.py",dagdir/"orchestration_practice.py")
    os.environ["AIRFLOW__CORE__DAGS_FOLDER"]=str(dagdir)
    import airflow
    from airflow.models import DagBag
    cli("db","migrate")
    bag=DagBag(dag_folder=str(dagdir),include_examples=False)
    require(not bag.import_errors and set(bag.dags)=={DAILY,FAULTS},"DAG discovery: "+str(bag.import_errors))
    password=secrets.token_urlsafe(24)
    cli("users","create","--username","reviewer","--firstname","Nexus","--lastname","Reviewer",
        "--role","Admin","--email","reviewer@example.invalid","--password",password)
    # Backfill uses the actual Airflow BackfillJob over a bounded logical interval.
    cmd=("dags","backfill",DAILY,"--start-date",DAYS[0],"--end-date",DAYS[1])
    cli(*cmd)
    first=published(root,"historical")
    first_runs=runs(DAILY)
    require(set(first)==set(DAYS) and len(first_runs)==2 and all(v["state"]=="success" for v in first_runs.values()),"initial backfill coverage")
    cli(*cmd,"--reset-dagruns","--yes")
    second=published(root,"historical")
    second_runs=runs(DAILY)
    require(first==second and len(second_runs)==2 and all(v["state"]=="success" for v in second_runs.values()),"backfill replay changed output")
    require(all(v["tasks"]["publish_partition"]["started_at"]!=first_runs.get(k,{}).get("tasks",{}).get("publish_partition",{}).get("started_at") for k,v in second_runs.items()),"backfill did not actually rerun")
    processes=[]
    try:
        for command,log in ((["airflow","scheduler"],"scheduler.log"),(["airflow","webserver","--hostname","127.0.0.1","--port","8080","--workers","1"],"webserver.log")):
            with (root/log).open("w") as fp:
                processes.append(subprocess.Popen(command,stdout=fp,stderr=subprocess.STDOUT))
        # Wait for the actual scheduler heartbeat and serialized DAG before triggering.
        deadline=time.monotonic()+90
        from airflow.models import DagModel
        from airflow.utils.session import create_session
        while time.monotonic()<deadline:
            require(processes[0].poll() is None,"scheduler exited before readiness")
            check=subprocess.run(["airflow","jobs","check","--job-type","SchedulerJob","--local"],capture_output=True,text=True,timeout=20)
            with create_session() as db:
                model=db.query(DagModel).filter(DagModel.dag_id==FAULTS).one_or_none()
                active=model is not None and model.is_active
            if check.returncode==0 and active:
                break
            time.sleep(3)
        else:
            raise TimeoutError("scheduler heartbeat or DAG discovery not ready")
        cli("dags","unpause",FAULTS)
        with create_session() as db:
            model=db.query(DagModel).filter(DagModel.dag_id==FAULTS).one()
            require(not model.is_paused,"fault DAG remained paused")
        def trigger(scenario):
            ident="practice_"+scenario+"_"+uuid4().hex[:10]
            cli("dags","trigger",FAULTS,"--run-id",ident,"--conf",json.dumps({"scenario":scenario}))
            return ident
        good=trigger("baseline")
        baseline=wait_for(FAULTS,good,"success")
        prior=published(root,"synthetic")
        require(bool(prior),"missing valid fixture publication")
        retry=trigger("retry")
        retry_run=wait_for(FAULTS,retry,"success")
        events=attempts(root,retry)
        require([e["outcome"] for e in events]==["retry","retry","validated"],"retry attempt sequence")
        gaps=[(datetime.fromisoformat(b["started_at"])-datetime.fromisoformat(a["ended_at"])).total_seconds() for a,b in zip(events,events[1:])]
        require(all(g>0 for g in gaps),"retry gap")
        after_retry=published(root,"synthetic")
        require(after_retry==prior,"retry changed fixture publication: "+json.dumps({"before":prior,"after":after_retry},sort_keys=True))
        bad=trigger("quality_failure")
        bad_run=wait_for(FAULTS,bad,"failed")
        require(bad_run["tasks"]["quality_gate"]["state"]=="failed" and bad_run["tasks"]["publish_partition"]["state"]=="upstream_failed","quality gate did not block publish")
        require(published(root,"synthetic")==prior,"failed quality gate changed release")
        # Clear only the selected logical date's quality gate and its downstream task.
        before_clear=runs(DAILY)
        target=next(k for k,v in before_clear.items() if v["logical_date"][:10]==DAYS[0])
        other=next(k for k,v in before_clear.items() if v["logical_date"][:10]==DAYS[1])
        # Airflow 2.11's Scheduler excludes BACKFILL_JOB task instances.
        # Keep the historical DAG paused; clear only the selected interval, then
        # resume its existing run via BackfillJob (no reset-dagruns or broad clear).
        cli("tasks","clear",DAILY,"--start-date",DAYS[0],"--end-date",DAYS[0],"--task-regex","^quality_gate$","--downstream","--yes")
        cleared=runs(DAILY)
        require(cleared[target]["tasks"]["quality_gate"]["state"] is None and
                cleared[target]["tasks"]["publish_partition"]["state"] is None,
                "target tasks were not cleared")
        require(cleared[target]["tasks"]["prepare"]==before_clear[target]["tasks"]["prepare"] and
                cleared[other]==before_clear[other],"clear escaped selected tasks/date")
        cli("dags","backfill",DAILY,"--start-date",DAYS[0],"--end-date",DAYS[0])
        after_clear=wait_for(DAILY,target,"success")
        final=published(root,"historical")
        require(final==second,"partition clear changed publication hashes")
        require(after_clear["tasks"]["publish_partition"]["started_at"]!=before_clear[target]["tasks"]["publish_partition"]["started_at"],"target was not rerun")
        require(after_clear["tasks"]["quality_gate"]["started_at"]!=before_clear[target]["tasks"]["quality_gate"]["started_at"],"quality gate did not rerun")
        require(after_clear["tasks"]["prepare"]==before_clear[target]["tasks"]["prepare"],"untargeted prepare task changed")
        require(runs(DAILY)[other]==before_clear[other],"unselected task instances changed")
        screens=capture_ui(out,"reviewer",password,retry)
        report={"airflow_version":airflow.__version__,"executor":"SequentialExecutor",
                "retry":{"dag_run_id":retry,"task_instances":retry_run["tasks"],"attempts":events,"observed_gaps_seconds":gaps,
                         "retry_delay_seconds":4,"exponential_backoff":True,"before":prior,"after":after_retry},
                "backfill":{"interval":list(DAYS),"first":first,"rerun":second,"initial_runs":first_runs,"rerun_runs":second_runs},
                "quality_gate":{"baseline_run_id":good,"failed_run_id":bad,"task_instances":bad_run["tasks"],
                                "before":prior,"after":published(root,"synthetic"),"attempts":attempts(root,bad)},
                "clear":{"target_run_id":target,"unaffected_run_id":other,"before":before_clear,"cleared":cleared,"after":runs(DAILY),
                         "before_publications":second,"after_publications":final},
                "screenshots":screens,"validation":{"retry":True,"backfill":True,"quality_gate":True,"partition_clear":True,"screenshots":True},
                "scope":"Two historical daily partitions; controlled synthetic retry and candidate corruption; one local scheduler and metadata database. Backfill reuses verified committed data; content hashes are checked again."}
        from nexus.supplemental import write_report
        write_report(out,"orchestration",report)
    except Exception:
        # Preserve diagnostics in job logs; never promote a failed run as evidence.
        for name in ("scheduler.log","webserver.log"):
            path=root/name
            if path.exists():
                print("NEXUS DIAGNOSTIC "+name+"\n"+"\n".join(path.read_text(errors="replace").splitlines()[-100:]),flush=True)
        raise
    finally:
        for p in reversed(processes):
            p.terminate()
        for p in processes:
            try:
                p.wait(timeout=15)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--root",type=Path,default=Path("data/orchestration-practice"))
    p.add_argument("--out",type=Path,default=Path("data/supplemental/orchestration"))
    a=p.parse_args()
    run(a.root,a.out)

if __name__=="__main__":
    main()
