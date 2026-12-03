'use strict';
// Deterministic static fallback; all numeric values come from the tracked report snapshot.
function renderStatic(s,index,reports={}){
 const escape=v=>String(v).replaceAll("&","&amp;").replaceAll("<","&lt;").replaceAll(">","&gt;").replaceAll('"',"&quot;");
 const fmt=v=>Number(v).toLocaleString("en-US");
 const latest=k=>s[k].at(-1);
 const cards=items=>'<div class="grid">'+items.map(([label,value,detail])=>`<div class="panel kpi"><span class="metriclabel">${escape(label)}</span><strong class="metric">${escape(value)}</strong><small>${escape(detail)}</small></div>`).join("")+'</div>';
 const section=(heading,summary,body="")=>`<section class="panel"><h2>${escape(heading)}</h2><p class="sub">${escape(summary)}</p>${body}</section>`;
 const link=(label,path)=>`<a href="${escape(path)}">${escape(label)}</a>`;
 const ice=latest("iceberg_runs"),comp=latest("targeted_compaction_runs"),back=latest("backfill_runs"),stream=latest("stream_runs"),cdc=latest("cdc_downstream_runs"),profile=latest("observability_runs"),control=latest("control_acceptance_runs");
 const before=ice.compaction.before.reduce((n,x)=>n+x.files,0),after=ice.compaction.after.reduce((n,x)=>n+x.files,0);
 const base="https://nex-platform.pages.dev";
 const pages=[
  ["Overview","","Historical market data transformed into reliable analytical datasets, with independently verified batch, streaming, storage and recovery experiments.",`<section class="hero"><p class="eyebrow">DATA ENGINEERING PORTFOLIO / V${escape(s.release_index.target_version)}</p><h2>From raw data to reliable data products.</h2><p class="sub">NEXUS processes historical trades into consistent datasets for market activity analysis, volume aggregation and historical reporting. The intended consumers are analytical models and analysts reviewing historical activity. The design prioritizes complete UTC partitions, exact aggregates and preserving the last validated result during failures; it does not establish a measured freshness target.</p></section>`+section("Start here","Three engineering cases for a quick project review.",`<div class="case-grid">${[["From raw data to analytics","/architecture/"],["Recovery after failure","/reliability/"],["Lakehouse maintenance","/data-platform/"]].map(([label,path])=>`<a class="case-card" href="${path}"><strong>${label}</strong></a>`).join("")}</div>`)+cards([(reports.warehouse?[ "Historical rows benchmarked",fmt(reports.warehouse.scales.at(-1).fact_rows),"Multi-day ClickHouse query experiment"]:["Canonical events",fmt(latest("reliability_runs").output_rows),"Historical symbol/day"]),["Warehouse backfill",fmt(back.totals.fact_rows),"Three partitions"],["Kafka replay",fmt(stream.messages_published),"Historical messages"],["Capabilities",fmt(s.release_index.capabilities.length),"Verified experiment groups"]])+section("Verified engineering outcomes","Historical compaction and independent data reconciliation.",cards([["Iceberg active files",`${before} → ${after}`,"Exact row parity"],["Target partition files",`${comp.file_summary.target_before} → ${comp.file_summary.target_after}`,"Other partitions preserved"]]))],
  ["Architecture","architecture","A shared Bronze and Silver data flow supports independent batch, replay, warehouse and lakehouse workloads.",section("Execution and data planes","Verified historical archive → Bronze → canonical Silver Parquet → Spark, Kafka replay, ClickHouse/dbt and Iceberg. Airflow coordinates the historical integration and validates engine reports.")+section("Engineering decisions","Exact decimals, UTC partitions, independent reconciliation and fail-closed publication.")],
  ["Data Pipelines","data-pipelines","Historical ingestion, bounded Kafka replay, Airflow validation and synthetic PostgreSQL CDC experiments.",section("Batch, streaming and orchestration","Python validates trade archives; Spark compares canonical rows and Kafka replay verifies final windows.",cards([["Canonical events",fmt(latest("reliability_runs").output_rows),"Historical batch"],["Replay messages",fmt(stream.messages_published),"Kafka"],["Backfill rows",fmt(back.totals.fact_rows),"Three partitions"]]))+section("Change data capture","Debezium captures PostgreSQL changes for downstream Iceberg and ClickHouse reconciliation.",cards([["Consumed offsets",fmt(cdc.consumed_offsets),"Synthetic CDC"]]))],
  ["Data Platform","data-platform","Typed Parquet, ClickHouse/dbt models and Iceberg snapshots with independent reconciliation.",section("Storage, modeling and serving","ClickHouse analytical models and Iceberg lakehouse snapshots support historical analysis and storage lifecycle experiments.",cards([["Active Iceberg files",`${before} → ${after}`,"Historical rewrite"],["Targeted compaction",`${comp.file_summary.target_before} → ${comp.file_summary.target_after}`,"Selected synthetic partition"],["Warehouse backfill",fmt(back.totals.fact_rows),"Three symbol/date partitions"],...(reports.warehouse?.validation.incremental_full_parity?[["Incremental / full Gold","Exact parity","Matching canonical hashes"]]:[])]))+section("Model lineage","dbt models and their declared dependencies.",`<ul>${latest("warehouse_runs").dbt.models.map(x=>`<li>${escape(x.name)} — ${escape(x.materialization)}; ${escape(x.depends_on.map(d=>d.split(".").at(-1)).join(", "))}</li>`).join("")}</ul>`)],
  ["Performance","performance","Controlled comparisons of storage layouts, file rewrites and equivalent query plans.",section("Measured engineering comparisons","File counts and exact output parity are primary outcomes. Local query timings are exploratory.",cards([["Iceberg active files",`${before} → ${after}`,"Historical rewrite"],["Targeted files",`${comp.file_summary.target_before} → ${comp.file_summary.target_after}`,"Synthetic fixture"]]))],
  ["Reliability","reliability","Failure recovery and quality checks protect validated datasets and reconcile downstream state.",section("Quality and recovery","Injected faults exercise publication isolation, checkpoint replay and worker recovery.",cards([["CDC offsets",fmt(cdc.consumed_offsets),"Synthetic source"],["Quality incidents",fmt(Object.keys(profile.incidents).length),"Isolated fault profiles"],["Worker recovery checks",fmt(Object.values(control.recovery.validation).filter(Boolean).length)+"/"+fmt(Object.keys(control.recovery.validation).length),"Local synthetic execution"]]))],
  ["Evidence & Docs","evidence-docs","Execution reports and reproduction guides for all verified engineering experiments.",section("Evidence registry",`${s.release_index.capabilities.length} verified capability groups.`, `<ul>${s.release_index.capabilities.map(c=>`<li>${escape(c.name)} — ${link("Archived evidence","/data/evidence/"+c.workflow_run_id+".json")}</li>`).join("")}</ul>`)],
  ["Platform Engineering","platform-engineering","Supporting experiments in local infrastructure, API delivery and durable task execution.",section("Infrastructure and control plane","Disposable infrastructure, a local read-only evidence API and SQLite task leases. This appendix supports the data engineering cases.")]
 ];
 pages[0][3]+="<section class=\"panel\" id=\"boundaries\"><h2>Boundaries</h2><p class=\"sub\">Experiments use historical datasets and controlled fixtures on bounded compute. They are not a production service: no live traffic, production SLA, general distributed throughput, availability, durability, recovery-time or exactly-once guarantee. Separate labs do not imply cross-system atomicity; experiment-specific limits are listed with each result.</p></section>";
 pages.find(p=>p[1]==="reliability")[3]+=`<section class="panel"><h2>Failure stories</h2><h3>CDC: recovering from a partial sink write</h3><p>Iceberg committed before the ClickHouse write. Checkpoint replay preserved the query identity and reconciled the final states. <a href="/data/evidence/${cdc.workflow_run_id}.json">Archived evidence</a></p><h3>Data quality: protecting the previous publication</h3><p>A duplicate-key fixture failed the quality gate; the previous validated record was preserved. <a href="/data/evidence/${profile.workflow_run_id}.json">Archived evidence</a></p></section>`;
 const supplementalTitles={orchestration:"Orchestration in practice",warehouse:"ClickHouse query execution",spark:"Spark execution mechanics",capacity:"Storage and capacity model"};
 for(const e of index.entries){
   const r=reports[e.kind],title=supplementalTitles[e.kind];
   const target=e.kind==="orchestration"?"data-pipelines":"performance";
   let description="Planned · awaiting reviewed execution evidence.";
   if(r){
     if(e.kind==="orchestration")description="Actual Airflow retry, backfill, gate rejection and task clear records; "+Object.keys(r.backfill.first).length+" historical partitions.";
     if(e.kind==="warehouse")description="QueryFinish scans, cache states and exact parity on "+fmt(r.scales.at(-1).fact_rows)+" historical rows.";
     if(e.kind==="spark")description="Execution plans, shuffle, spill and task partition counters on "+fmt(r.source.rows)+" historical rows.";
     if(e.kind==="capacity")description="Modeled scenarios using measured bytes and the retrieved AWS storage price; "+r.price.region+".";
   }
   const href=r?link("Supplemental report","/data/supplemental/"+e.kind+"/report.json"):"";
   let highlights="";
   if(r&&e.kind==="warehouse"){
     const v=r.scales.at(-1),order=[["Fact scan","fact_scan"],["Minute mart","minute_mart"],["Daily mart","daily_mart"]];
     highlights=cards(order.map(([label,key])=>[label,fmt(v.strategies[key].warm_mark.median.query_duration_ms)+" ms",fmt(v.strategies[key].warm_mark.median.read_bytes)+" B read · warm mark cache"]));
   }
   if(r&&e.kind==="spark"){
     const order=[["Sort merge","sort_merge"],["Broadcast","broadcast"],["Adaptive","adaptive"]];
     highlights=cards(order.map(([label,key])=>[label,fmt(r.strategies[key].execution.totals.shuffle_read_bytes)+" B","Shuffle read · historical trades and synthetic dimension"]));
   }
   if(r&&e.kind==="capacity"){
     highlights=cards(r.scales.flatMap(scale=>r.scenarios.filter(x=>x.scale===scale&&x.layer==="iceberg_after").map(x=>[fmt(scale)+"× modeled scenario",Number(x.modeled_bytes/r.price.billing_unit_bytes).toFixed(3)+" GiB","Iceberg after compaction · storage-only USD "+Number(x.s3_equivalent_usd_month).toFixed(4)+" / month"])));
   }
   pages.find(p=>p[1]===target)[3]+=section(title,description,highlights+href);
 }
 pages.find(p=>p[1]==="evidence-docs")[3]+=section("Supplemental evidence","Linked to existing capability groups.",'<ul>'+index.entries.map(e=>'<li>'+escape(supplementalTitles[e.kind])+' — '+escape(e.status==="passed"?(e.kind==="capacity"?"Modeled · checked":"Reviewed"):"Planned")+(reports[e.kind]?' — '+link("Report","/data/supplemental/"+e.kind+"/report.json"):"")+'</li>').join("")+'</ul>');

 const nav=pages.map(([name,path])=>`<a href="/${path?path+"/":""}">${escape(name)}</a>`).join("");
 const result={};
 for(const [name,path,desc,body] of pages){
   const route="/"+(path?path+"/":""),title=name+" | NEXUS";
   result[(path?path+"/":"")+"index.html"]=`<!doctype html>\n<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${escape(title)}</title><meta name="description" content="${escape(desc)}"><meta property="og:title" content="${escape(title)}"><meta property="og:description" content="${escape(desc)}"><meta property="og:type" content="website"><meta property="og:url" content="${base+route}"><meta property="og:image" content="${base}/assets/og-preview.svg"><link rel="canonical" href="${base+route}"><link rel="stylesheet" href="/style.css"><script src="/app.js" defer></script></head><body><a class="skip-link" href="#content">Skip to content</a><aside><div class="brand"><span class="mark">N</span><div>NEXUS<small>DATA ENGINEERING</small></div></div><nav id="nav" aria-label="Main navigation">${nav}</nav><div class="sidefoot">NEXUS / ENGINEERING LAB</div></aside><main><header><span>WORKSPACE / <span id="crumb">${escape(name)}</span></span><a href="https://github.com/Atlas0111/nex_platform">Repository ↗</a></header><div id="content" tabindex="-1"><h1>${escape(name)}</h1>${body}</div><footer>NEXUS · Historical data and controlled experiments</footer></main></body></html>\n`;
 }
 return result;
}
const fs=require('node:fs'),path=require('node:path');
const root=path.resolve(__dirname,'../frontend');
const snapshot=JSON.parse(fs.readFileSync(path.join(root,'data/snapshot.json'),'utf8'));
const index=JSON.parse(fs.readFileSync(path.join(root,'data/supplemental/index.json'),'utf8'));
const reports=Object.fromEntries(index.entries.filter(e=>e.status==='passed').map(e=>[e.kind,JSON.parse(fs.readFileSync(path.join(root,'data/supplemental',e.kind,'report.json'),'utf8'))]));
const check=process.argv.includes('--check');
for(const [name,html] of Object.entries(renderStatic(snapshot,index,reports))){const target=path.join(root,name);if(check){if(!fs.existsSync(target)||fs.readFileSync(target,'utf8')!==html)throw Error('Stale static page: '+name);}else{fs.mkdirSync(path.dirname(target),{recursive:true});fs.writeFileSync(target,html);}}
console.log('Static pages '+(check?'verified':'generated')+': '+Object.keys(renderStatic(snapshot,index,reports)).length);
