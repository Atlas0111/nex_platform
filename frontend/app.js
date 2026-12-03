'use strict';
const pages = ['Overview','Architecture','Data Pipelines','Data Platform','Performance','Reliability','Evidence & Docs','Platform Engineering'];
const slug = s => s.toLowerCase().replace(' & ',' ').replaceAll(' ','-');
const legacyRoutes={'pipelines':'Data Pipelines','developer-hub':'Evidence & Docs'};
const nav = document.getElementById('nav');
const content = document.getElementById('content');
let snapshot = null, loadError = false, distribution = null;
function el(tag, value, cls){const e=document.createElement(tag);if(value!==undefined)e.textContent=value;if(cls)e.className=cls;return e;}
function panel(title, text){const e=el('section',undefined,'panel');e.append(el('h2',title),el('p',text,'sub'));return e;}
function status(v){return el('span',({not_run:'Not run',passed:'Passed',failed:'Failed'})[v]||'Unknown','status '+v);}
function utcMinute(v){if(typeof v!=='string'||! /^\d{4}-\d{2}-\d{2}T/.test(v))return v;const d=new Date(v);return Number.isNaN(d.getTime())?v:d.toISOString().slice(0,16).replace('T',' ')+' UTC';}
function shortId(value){
 const full=String(value),wrap=el('span',undefined,'identifier'),shown=el('code',full.slice(0,8)+'…'),button=el('button','Copy','copy-id');shown.title=full;button.type='button';button.setAttribute('aria-label','Copy full identifier '+full);
 button.addEventListener('click',async()=>{try{if(!navigator.clipboard)throw Error('Clipboard unavailable');await navigator.clipboard.writeText(full);button.textContent='Copied';}catch{const input=el('input');input.value=full;input.readOnly=true;input.setAttribute('aria-label','Full identifier');wrap.replaceChildren(input);input.focus();input.select();}});wrap.append(shown,button);return wrap;
}
function labeledId(label,value){const p=el('p',undefined,'sub');p.append(document.createTextNode(label+' '),shortId(value));return p;}
function cellValue(value,header){
 if(value instanceof Node)return value;const v=String(value);
 if(/^[a-f0-9]{40}$|^[a-f0-9]{64}$/i.test(v)||(/snapshot|parent id/i.test(header)&&/^\d{12,}$/.test(v)))return shortId(v);
 return document.createTextNode(String(utcMinute(v)));
}
function table(headers, rows){const wrap=el('div',undefined,'tablewrap'), t=el('table'), h=el('thead'), hr=el('tr');headers.forEach(x=>hr.append(el('th',x)));h.append(hr);t.append(h);const b=el('tbody');rows.forEach(row=>{const r=el('tr');row.forEach((x,i)=>{const c=el('td');c.append(cellValue(x,headers[i]||''));r.append(c);});b.append(r);});t.append(b);wrap.append(t);const result=r=>String(r[1] instanceof Node?r[1].textContent:r[1]).trim();if(headers.length===2&&rows.length>0&&/^(result|status)$/i.test(headers[1])&&rows.every(r=>/^(passed|failed|pass|fail|not run|unknown)$/i.test(result(r)))){const passed=rows.filter(r=>/^(passed|pass)$/i.test(result(r))).length,d=el('details',undefined,'check-details');d.open=passed!==rows.length;d.append(el('summary',passed+'/'+rows.length+' passed · '+headers[0]),wrap);return d;}return wrap;}
function runLink(r){if(!Number.isSafeInteger(r.workflow_run_id)||!snapshot?.runs?.some(x=>x.workflow_run_id===r.workflow_run_id))return '—';const wrap=el('span');const a=el('a','Archived evidence');a.href='/data/evidence/'+r.workflow_run_id+'.json';a.target='_blank';a.rel='noopener noreferrer';wrap.append(a);if(distribution?.original_workflow_links&&typeof r.workflow_url==='string'&&/^https:\/\/github\.com\/[A-Za-z0-9-]+\/[A-Za-z0-9_.-]+\/actions\/runs\/\d+$/.test(r.workflow_url)){const original=el('a','Original run');original.href=r.workflow_url;original.target='_blank';original.rel='noopener noreferrer';wrap.append(document.createTextNode(' · '),original);}return wrap;}
const fmt=n=>typeof n==='number'?n.toLocaleString('en-US',{maximumFractionDigits:3}):'—';
const latest=k=>snapshot?.[k]?.at(-1);
function repoLink(label,path){const a=el('a',label);a.href=distribution.repository+'/'+path;a.target='_blank';a.rel='noopener noreferrer';return a;}
function metric(label,value,detail){const p=el('div',undefined,'panel kpi');p.append(el('span',label,'metriclabel'),el('strong',value,'metric'),el('small',detail));return p;}
function hero(){
 const p=el('section',undefined,'hero');p.append(el('p','DATA ENGINEERING PORTFOLIO / V'+snapshot.release_index.target_version,'eyebrow'),el('h2','From raw data to reliable data products.'),el('p','NEXUS processes historical trades into consistent datasets for market activity analysis, volume aggregation and historical reporting. The intended consumers are analytical models and analysts reviewing historical activity. The design prioritizes complete UTC partitions, exact aggregates and preserving the last validated result during failures; it does not establish a measured freshness target.','sub'));
 const links=el('div',undefined,'actions');const ar=el('a','Explore architecture','primary');ar.href='#architecture';const ev=el('a','Explore verified evidence');ev.href='#evidence-docs';links.append(ar,ev,repoLink('Source code',''));p.append(links);return p;
}
function outcomeCards(){
 const k=latest('stream_runs'),i=latest('iceberg_runs'),t=latest('targeted_compaction_runs'),b=latest('backfill_runs');
 if(!k||!i||!t||!b)return;
 const p=panel('Verified engineering outcomes','Selected results from historical data and synthetic tests.'),g=el('div',undefined,'grid outcomes');
 const before=i.compaction.before.reduce((n,x)=>n+x.files,0),after=i.compaction.after.reduce((n,x)=>n+x.files,0);
 g.append(metric('Iceberg active files',before+' → '+after,'Historical compaction; exact row parity'),metric('Target partition files',t.file_summary.target_before+' → '+t.file_summary.target_after,'Other partitions preserved'),metric('Warehouse backfill',fmt(b.totals.fact_rows),'Three symbol/date partitions'),metric('Kafka replay',fmt(k.messages_published),'Historical messages; matching final windows'));p.append(g);content.append(p);
}

function startHere(){
 const p=panel('Start here','Three engineering cases for a quick project review.');
 const g=el('div',undefined,'case-grid');for(const [n,title,description,path] of [['01','From raw data to analytics','See the architecture and historical data flow.','#architecture'],['02','Recovery after failure','Follow checkpoint replay and worker recovery.','#reliability'],['03','Lakehouse maintenance','See snapshot history and compaction.','#data-platform/icebergEvidence']]){const link=el('a',undefined,'case-card');link.href=path;link.append(el('span',n,'case-number'),el('strong',title),el('small',description));g.append(link);}p.append(g,el('p','Three-minute review: architecture → reliability → lakehouse.','sub'));content.append(p);
}
function overview(){
 content.append(hero());startHere();
 const integrated=latest('reliability_runs'),backfill=latest('backfill_runs'),stream=latest('stream_runs'),g=el('div',undefined,'grid overview-kpis');
 const measured=supplementalReports.warehouse?.scales.at(-1);
 g.append(measured?metric('Historical rows benchmarked',fmt(measured.fact_rows),'Multi-day ClickHouse query experiment'):metric('Canonical events',fmt(integrated.output_rows),'One historical symbol/day'),metric('Verified capabilities',fmt(snapshot.release_index.capabilities.length),'Independent experiment groups'),metric('Backfill rows',fmt(backfill.totals.fact_rows),'Separate three-partition experiment'),metric('Kafka messages',fmt(stream.messages_published),'Historical replay'));
 content.append(g,el('p','Row counts overlap across experiments and must not be added.','sub'));
 const stack=panel('Engineering stack','Verified technologies across independently scoped workloads.');
 const tags=el('div',undefined,'stack-tags');['Python','PyArrow','Spark','Kafka','Flink','Airflow','PostgreSQL','Debezium','Iceberg','S3-compatible storage','ClickHouse','dbt','Trino','OpenLineage','Terraform','Docker','SQLite'].forEach(x=>tags.append(el('span',x,'tech-tag')));stack.append(tags);content.append(stack);
 const domains=el('div',undefined,'domain-grid');for(const [title,description,hash] of [['Data pipelines','Batch, event-time processing, CDC and backfill','data-pipelines'],['Data platform','Storage, snapshots, modeling and federation','data-platform'],['Performance','Measured comparisons with exact output parity','performance'],['Reliability','Quality gates, retries, rollback and recovery','reliability'],['Evidence & docs','Search every verified capability and reproduce results','evidence-docs']]){const link=el('a',undefined,'domain-card');link.href='#'+hash;link.append(el('strong',title),el('small',description),el('span','Explore →','domain-arrow'));domains.append(link);}content.append(domains);
 outcomeCards();const p=panel('Explore the evidence','Last archived execution: '+utcMinute(snapshot.last_completed_run));const l=el('a','Browse all '+snapshot.release_index.capabilities.length+' capabilities');l.href='#evidence-docs';p.append(l);content.append(p,boundaries());
}
const copy={Architecture:['Target architecture','Verified Bronze / Silver source shared by independent Spark batch, Kafka replay, ClickHouse/dbt and Iceberg experiments. Airflow runs the modules sequentially; the final gate checks fresh reports. No direct Iceberg-to-ClickHouse load or cross-engine atomic transaction is claimed.'],Pipelines:['Pipeline runs','Historical ETL and bounded Airflow orchestration. Spark batch has a separate execution and parity workflow; Kafka replay and checkpoint recovery have a separate integration workflow.'], 'Data Platform':['Storage & modeling','Bronze checksum-addressed ZIP archives and versioned Silver Parquet. ClickHouse facts, dbt dimensions and incremental Gold marts have a separate warehouse lab. Iceberg snapshots, schema and partition evolution, and rollback have a separate lakehouse lab.'],Performance:['Benchmark evidence','Spark SQL experiments compare equivalent outputs, repeated timings and actual physical plans. Measured results and physical plans are shown below when published.'],Reliability:['Quality & recovery','Contract validation, exact duplicate handling and fail-closed partition publication. Streaming recovery tests inject a sink-commit failure and verify checkpoint replay.'],'Developer Hub':['Reproduce the platform','Use Python 3.11+ and the repository README. Run the offline tests and serve the frontend directory. See the milestone guides under docs/ for reproducible module workflows and the integrated reliability gate.']};
function partitionEvidence(page){const runs=snapshot?.runs||[], parts=runs.flatMap(r=>r.partitions||[]);if(!parts.length)return;const p=panel('Validated partition evidence','Published ETL partitions.');if(page==='Pipelines'){p.append(table(['Symbol','UTC source date','Input rows','Output rows','Duplicates','Cache hit','Transform (s)'],parts.map(x=>[x.symbol,x.source_date,x.input_rows,x.output_rows,x.duplicates,x.cache_hit?'Yes':'No',x.duration_seconds])));}else if(page==='Data Platform'){p.append(table(['Symbol','UTC source date','Archive bytes','Parquet bytes','Generation'],parts.map(x=>[x.symbol,x.source_date,x.archive_bytes,x.parquet_bytes,x.generation])));}else if(page==='Reliability'){p.append(table(['Partition','Rejected rows','Validated rules'],parts.map(x=>[x.symbol+' / '+x.source_date,x.rejected_rows,(x.quality_rules||[]).join(', ')])));}else{return;}content.append(p);}
function sparkEvidence(page){const runs=snapshot?.spark_runs||[];if(!runs.length)return;const s=runs[runs.length-1];if(page==='Performance'){const p=panel('Spark execution & benchmarks','Historical data · Single-host local mode · '+s.spark_version+' · '+s.symbol+' / '+s.source_date);p.append(table(['Stage','Seconds'],Object.entries(s.timings||{}).filter(([k,v])=>typeof v==='number').map(([k,v])=>[k.replaceAll('_',' '),v.toFixed(3)])));p.append(el('p',s.experiments.methodology,'sub'));for(const [name,group] of Object.entries(s.experiments).filter(([k,v])=>typeof v==='object')){p.append(el('h3',name.replaceAll('_',' ')));const strategies=Object.entries(group).filter(([k,v])=>v&&typeof v==='object'&&Array.isArray(v.seconds));p.append(table(['Strategy','Trial 1 (ms)','Trial 2 (ms)','Trial 3 (ms)','Median (ms)'],strategies.map(([k,v])=>[k.replaceAll('_',' '),...v.seconds.map(x=>(x*1000).toFixed(3)),(v.median_seconds*1000).toFixed(3)])));for(const [k,v] of strategies){const d=el('details');d.append(el('summary','Physical plan: '+k.replaceAll('_',' ')),el('pre',v.physical_plan));p.append(d);}}p.append(runLink(s));content.append(p);}else if(page==='Pipelines'||page==='Reliability'){const p=panel('Spark / Python reconciliation','Exact comparison of all canonical columns; operational metadata excluded.');p.append(table(['Input','Output','Duplicates','Spark only','Python only'],[[s.input_rows,s.output_rows,s.duplicates,s.parity.spark_only,s.parity.reference_only]]),runLink(s));content.append(p);}}
function streamEvidence(page){const runs=snapshot?.stream_runs||[];if(!runs.length)return;const s=runs[runs.length-1];if(page==='Pipelines'||page==='Performance'){const p=panel('Kafka / Spark Structured Streaming','Bounded historical replay · '+s.symbol+' / '+s.source_date+' UTC · '+s.topic_partitions+' Kafka partitions');p.append(table(['Published','Accepted','Late dropped','Output windows','Batch parity'],[[s.messages_published,s.accepted_events,s.late_events_dropped,s.output_windows,s.batch_parity?'Passed':'Failed']]));p.append(table(['Phase','Acknowledged','Producer (events/s)','Catch-up (s)','Checkpoint offsets'],s.phases.map(x=>[x.name,x.producer.messages,x.producer.messages_per_second,x.consumer.seconds,JSON.stringify(x.offsets)])));p.append(runLink(s));content.append(p);}else if(page==='Reliability'){const p=panel('Checkpoint and sink recovery','Injected failure after transactional sink commit and before Spark checkpoint commit.');p.append(table(['Failed batch','Replay attempts','Recovery (s)','Same query ID','Exact parity'],[[s.recovery.failed_batch_id,s.recovery.replayed_batch_attempts,s.recovery.recovery_seconds,s.recovery.same_query_id?'Yes':'No',s.recovery.sink_parity_after_restart?'Passed':'Failed']]));p.append(table(['Phase','Watermark','Dropped rows'],s.phases.map(x=>[x.name,x.consumer.watermark||'—',x.consumer.late_rows_dropped])));p.append(runLink(s));content.append(p);}}
function warehouseEvidence(page){const runs=snapshot?.warehouse_runs||[];if(!runs.length)return;const s=runs[runs.length-1];if(page==='Data Platform'||page==='Pipelines'){const p=panel('ClickHouse / dbt warehouse','Historical batch · '+s.symbol+' / '+s.source_date+' · ClickHouse '+s.clickhouse_version+' · dbt '+s.dbt_version);p.append(table(['Silver rows','Fact rows','Minute mart rows','Daily mart rows'],[[s.input_rows,s.fact_rows,s.minute_rows,s.daily_rows]]));p.append(el('h3','Model lineage'),modelLineage(s.dbt.models),table(['Model','Materialization','Depends on'],s.dbt.models.map(m=>[m.name,m.materialization,m.depends_on.join(', ')])));p.append(el('h3','Active storage'),table(['Table','Rows','Bytes','Parts'],s.storage.map(x=>[x.table,x.rows,x.bytes,x.parts])));p.append(runLink(s));content.append(p);}else if(page==='Reliability'){const p=panel('Warehouse validation','Independent exact-decimal oracle and repeated partition replacement.');p.append(table(['Validation','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])));for(const [name,results] of [['Initial dbt build',s.dbt.initial_results],['Incremental dbt build',s.dbt.incremental_results]]){p.append(el('h3',name),table(['Node','Kind','Result'],results.map(x=>[x.name,x.kind,x.status])));}p.append(runLink(s));content.append(p);}else if(page==='Performance'){const p=panel('Warehouse query performance',s.benchmark.methodology);p.append(table(['Stage','Seconds'],Object.entries(s.timings).map(([k,v])=>[k.replaceAll('_',' '),v.toFixed(3)])));p.append(table(['Strategy','Trial 1 (ms)','Trial 2 (ms)','Trial 3 (ms)','Median (ms)'],Object.entries(s.benchmark.strategies).map(([k,v])=>[k.replaceAll('_',' '),...v.seconds.map(t=>(t*1000).toFixed(3)),(v.median_seconds*1000).toFixed(3)])));p.append(runLink(s));content.append(p);}}
function icebergEvidence(page){const runs=snapshot?.iceberg_runs||[];if(!runs.length)return;const s=runs[runs.length-1];if(page==='Data Platform'||page==='Pipelines'){const p=panel('Apache Iceberg lakehouse',s.catalog+' · Iceberg '+s.iceberg_version+' · '+s.symbol+' / '+s.source_date+' UTC');p.append(table(['Input','Output','Initial rows','Appended rows'],[[s.input_rows,s.output_rows,s.initial_rows,s.appended_rows]]));p.append(el('h3','Snapshot lineage'),snapshotLineage(s),el('p','Muted branch: snapshot no longer on the current ancestry.','sub'),table(['Snapshot ID','Parent ID','Operation','Committed UTC'],s.snapshots.map(x=>[x.snapshot_id,x.parent_id||'—',x.operation,x.committed_at])));p.append(el('h3','Schema evolution'),table(['Added field','Existing null rows','New tagged rows'],[[s.schema_evolution.added_column,s.schema_evolution.old_rows_null,s.schema_evolution.new_rows_tagged]]));p.append(el('h3','Partition evolution'),el('p',s.partition_evolution.initial+' → '+s.partition_evolution.evolved,'sub'),table(['Spec ID','Files','Rows','Bytes'],s.partition_evolution.specs_after_append.map(x=>[x.spec_id,x.files,x.rows,x.bytes])));p.append(runLink(s));content.append(p);}else if(page==='Reliability'){const p=panel('Iceberg snapshot and rollback validation','Canonical data is reconciled in both directions; the MERGE correction changes a synthetic metadata field only.');p.append(table(['Validation','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])));p.append(table(['Stage','Snapshot ID'],Object.entries(s.snapshot_refs).map(([k,v])=>[k.replaceAll('_',' '),v])));p.append(table(['Made current UTC','Snapshot ID','Current ancestor'],s.history.map(x=>[x.made_current_at,x.snapshot_id,x.is_current_ancestor?'Yes':'No'])));p.append(runLink(s));content.append(p);}else if(page==='Performance'){const p=panel('Iceberg file rewrite and commit timings',s.scope);p.append(table(['Stage','Seconds'],Object.entries(s.timings).map(([k,v])=>[k.replaceAll('_',' '),v.toFixed(3)])));const total=(rows,k)=>rows.reduce((a,x)=>a+x[k],0);p.append(table(['State','Data files','Rows','Bytes'],[['Before rewrite',total(s.compaction.before,'files'),total(s.compaction.before,'rows'),total(s.compaction.before,'bytes')],['After rewrite',total(s.compaction.after,'files'),total(s.compaction.after,'rows'),total(s.compaction.after,'bytes')]]));p.append(runLink(s));content.append(p);}}
function reliabilityEvidence(page){const runs=snapshot?.reliability_runs||[];if(!runs.length)return;const s=runs[runs.length-1];if(page==='Reliability'||page==='Pipelines'){const p=panel('Integrated Airflow reliability gate',s.symbol+' / '+s.source_date+' UTC · '+s.output_rows+' verified Silver rows');p.append(table(['Engine','Run ID','Mode','Rows or sample messages','Result'],s.engines.map(x=>[x.name,x.run_id,x.mode,x.rows,status(x.status)])));p.append(el('h3','Cross-engine evidence checks'),table(['Rule','Result'],s.checks.map(x=>[x.rule.replaceAll('_',' '),status(x.status)])));p.append(el('h3','Isolated fault scenarios'),table(['Scenario','Result'],Object.entries(s.faults).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])));p.append(runLink(s));content.append(p);}else if(page==='Performance'){const p=panel('Integrated task wall time','Sequential Airflow tasks, including subprocess startup and engine-specific setup; not comparable to isolated microbenchmarks.');p.append(table(['Task','Seconds'],Object.entries(s.task_seconds).map(([k,v])=>[k.replaceAll('_',' '),v.toFixed(3)])));p.append(runLink(s));content.append(p);}}
const SVGNS='http://www.w3.org/2000/svg';let diagramCount=0;
function graphElement(tag,attrs={}){const n=document.createElementNS(SVGNS,tag);for(const [k,v] of Object.entries(attrs))n.setAttribute(k,String(v));return n;}
function diagram(title,nodes,edges,width,height){
 const wrap=el('div',undefined,'diagram-wrap');wrap.tabIndex=0;wrap.setAttribute('role','region');wrap.setAttribute('aria-label',title+' diagram');
 const svg=graphElement('svg',{viewBox:'0 0 '+width+' '+height,role:'img','aria-label':title,class:'diagram'});
 const label=graphElement('title');label.textContent=title;svg.append(label);
 const defs=graphElement('defs'),id='arrow-'+(++diagramCount),marker=graphElement('marker',{id,viewBox:'0 0 10 10',refX:9,refY:5,markerWidth:6,markerHeight:6,orient:'auto'});marker.append(graphElement('path',{d:'M0 0 L10 5 L0 10 z',class:'diagram-arrow'}));defs.append(marker);svg.append(defs);
 const byId=new Map(nodes.map(n=>[n.id,n]));
 for(const [from,to] of edges){const f=byId.get(from),t=byId.get(to);if(!f||!t)continue;const x=f.x+f.w,y=f.y+f.h/2,tx=t.x,ty=t.y+t.h/2,mid=(x+tx)/2;svg.append(graphElement('path',{d:'M'+x+' '+y+' H'+mid+' V'+ty+' H'+tx,class:'diagram-edge','marker-end':'url(#'+id+')'}));}
 for(const n of nodes){const g=graphElement('g'),rect=graphElement('rect',{x:n.x,y:n.y,width:n.w,height:n.h,rx:7,class:'diagram-node'+(n.muted?' inactive':'')});g.append(rect);const tooltip=graphElement('title');tooltip.textContent=n.full||n.label.join(' · ');g.append(tooltip);n.label.forEach((line,i)=>{const t=graphElement('text',{x:n.x+n.w/2,y:n.y+n.h/2+(i-(n.label.length-1)/2)*17+4,'text-anchor':'middle',class:i===0?'diagram-name':'diagram-detail'});t.textContent=line;g.append(t);});svg.append(g);}
 wrap.append(svg);return wrap;
}
function historicalArchitecture(){
 const nodes=[{id:'source',x:12,y:138,w:116,h:58,label:['Trade archives','Binance']},{id:'bronze',x:152,y:138,w:116,h:58,label:['Bronze','Verified ZIP']},{id:'silver',x:292,y:138,w:124,h:58,label:['Silver','Typed Parquet']},...['Spark batch','Kafka / Spark','ClickHouse / dbt','Iceberg'].map((name,i)=>({id:'engine'+i,x:451,y:20+i*78,w:150,h:57,label:[name,['Batch parity','Historical replay','Analytical models','Snapshots'][i]]})),{id:'gate',x:636,y:138,w:151,h:58,label:['Airflow gate','Report validation']}];
 const edges=[['source','bronze'],['bronze','silver'],...Array.from({length:4},(_,i)=>['silver','engine'+i]),...Array.from({length:4},(_,i)=>['engine'+i,'gate'])];
 return diagram('Historical data flow and independent engine checks',nodes,edges,800,334);
}
function modelLineage(models){
 const all=new Map(models.map(m=>[m.name,{name:m.name,detail:m.materialization,parents:m.depends_on.map(d=>d.split('.').at(-1))}]));
 for(const m of [...all.values()])for(const p of m.parents)if(!all.has(p))all.set(p,{name:p,detail:'source',parents:[]});
 return dependencyDiagram('dbt model lineage',all);
}
function dependencyDiagram(title,all){
 const depth=new Map(),visiting=new Set();
 function level(id){if(depth.has(id))return depth.get(id);if(visiting.has(id))return 0;visiting.add(id);const p=all.get(id)?.parents.filter(x=>all.has(x))||[];const d=p.length?1+Math.max(...p.map(level)):0;visiting.delete(id);depth.set(id,d);return d;}
 const layers=new Map();for(const id of all.keys()){const d=level(id);if(!layers.has(d))layers.set(d,[]);layers.get(d).push(id);}
 const ncols=Math.max(...layers.keys())+1,nrows=Math.max(...[...layers.values()].map(x=>x.length)),w=180,h=58,width=ncols*210+12,height=Math.max(140,nrows*85+20),nodes=[],edges=[];
 for(const [d,ids] of layers)ids.forEach((id,i)=>{const n=all.get(id);nodes.push({id,x:12+d*210,y:(height-(ids.length*85-27))/2+i*85,w,h,label:[n.name,n.detail],full:n.full,muted:n.muted});for(const p of n.parents)if(all.has(p))edges.push([p,id]);});
 return diagram(title,nodes,edges,width,height);
}
function snapshotLineage(s){
 const current=new Set(s.history.filter(x=>x.is_current_ancestor).map(x=>x.snapshot_id)),all=new Map(s.snapshots.map(x=>[x.snapshot_id,{name:x.operation,detail:String(x.snapshot_id).slice(0,8)+'…',full:x.snapshot_id+' · '+utcMinute(x.committed_at),parents:x.parent_id?[x.parent_id]:[],muted:!current.has(x.snapshot_id)}]));
 return dependencyDiagram('Iceberg snapshot commit tree',all);
}
function storySteps(title,steps){
 const list=el('ol',undefined,'story-timeline');list.setAttribute('aria-label',title);for(const [label,description] of steps){const item=el('li');item.append(el('strong',label),el('p',description,'sub'));list.append(item);}return list;
}
function kafkaTimeline(s){
 const fault=s.recovery,initial=s.phases.find(p=>p.name==='initial'),recovered=s.phases.find(p=>p.name==='recovery'),late=s.phases.find(p=>p.name==='late_event');
 const offsets=p=>Object.entries(p.offsets).map(([k,v])=>'P'+k+': '+fmt(v)).join(' · ');
 return storySteps('Kafka checkpoint recovery',[
 ['Initial checkpoint',offsets(initial)+' · '+fmt(initial.consumer.input_rows)+' rows consumed'],
 ['Injected failure','Batch '+fault.failed_batch_id+' · '+fault.injected_fault],
 ['Resume from checkpoint',offsets(recovered)+' · '+fmt(fault.recovery_seconds)+' s recovery; same query ID: '+(fault.same_query_id?'yes':'no')],
 ['Late event and reconciliation',offsets(late)+' · '+late.consumer.late_rows_dropped+' late row dropped; sink parity: '+(fault.sink_parity_after_restart?'passed':'failed')]
 ]);
}
function architecture(){
 const p=panel('Execution and data planes','Historical data flow and independently executed later experiments.');
 p.append(historicalArchitecture(),el('p','Shared Silver source, independent engine runs and a final report check. CDC, Flink and later platform experiments run separately.','sub'));const layers=el('div',undefined,'architecture-layers');
 for(const [title,desc,items] of [
 ['Data plane','Source contracts and independently verified consumers',[['Historical source','Verified Binance archive → Bronze → canonical Silver'],['Synthetic sources','PostgreSQL WAL / Debezium; typed CSV and JSONL fixtures'],['Batch & streaming','Spark / Kafka / Flink; event time, checkpoints and replay'],['Storage & serving','Parquet / S3 / Iceberg; ClickHouse / dbt / Trino']]],
 ['Control plane','Bounded orchestration and infrastructure experiments',[['Execution','Airflow sequence; SQLite DAG claims and lease recovery'],['Infrastructure','Terraform lifecycle; disposable Docker services'],['Admission & audit','Local role fixtures, policy limits and hash-linked audit']]],
 ['Evidence plane','Reviewed outputs and local verification, not runtime monitoring',[['Quality & lineage','Exact parity, fail-closed publication, OpenLineage'],['Evidence delivery','Read-only local API; archived JSON; static console']]]]){
 const layer=el('section',undefined,'plane');layer.append(el('h3',title),el('p',desc,'sub'));const cards=el('div',undefined,'plane-grid');for(const [n,v] of items){const card=el('div',undefined,'arch-node');card.append(el('strong',n),el('small',v));cards.append(card);}layer.append(cards);layers.append(layer);}
 p.append(layers);content.append(p);
 const decisions=panel('Engineering decisions','Trade-offs and scope supported by the implementation.');
 for(const [n,d] of [['Exact decimals and UTC','Decimal(38,18) and explicit timestamp units avoid silent rounding and date ambiguity.'],['Fail-closed publication','Conflicting keys or failed quality checks prevent a new committed generation.'],['Independent parity','Spark, warehouse and lakehouse results are checked against independent references rather than relying on row counts alone.'],['Iceberg snapshots','Versioned reads, scoped overwrite and recovery preserve inspectable historical state.'],['Ephemeral compute','Bounded experiments keep reproduction costs low.']]){const row=el('div',undefined,'decision');row.append(el('strong',n),el('p',d,'sub'));decisions.append(row);}decisions.append(repoLink('Read the architecture decisions','blob/main/docs/DECISIONS.md'));content.append(decisions);
}
function developer(){
 const p=panel('Runbooks and source','Start with the repository overview, architecture and local reproduction. Individual experiment guides are available in the evidence index.');
 const grid=el('div',undefined,'doc-links');for(const [label,path] of [['Project overview','README.md'],['Architecture','docs/ARCHITECTURE.md'],['Architecture decisions','docs/DECISIONS.md'],['Data pipelines','docs/PIPELINES.md'],['Storage and serving','docs/DATA_PLATFORM.md'],['Quality and recovery','docs/RELIABILITY.md'],['Platform engineering','docs/PLATFORM_ENGINEERING.md'],['Reproduce and verify','docs/REPRODUCE.md']])grid.append(repoLink(label,'blob/main/'+path));p.append(grid);
 const d=el('details');d.append(el('summary','Local verification commands'),el('pre','python3.11 -m venv .venv\nsource .venv/bin/activate\npython -m pip install -r requirements-etl.txt\nPYTHONPATH=src python -m unittest discover -s tests -v\nPYTHONPATH=src python -m nexus.reliability\npython -m http.server 8000 --directory frontend'));p.append(d,repoLink('Public repository Actions','actions'));content.append(p);
}
function backfillEvidence(page){const s=latest('backfill_runs');if(!s)return;if(page==='Data Platform'||page==='Pipelines'){const p=panel('Multi-partition warehouse backfill','Historical batch · two symbols · two UTC dates · separate from v1.0 single-partition metrics.');const g=el('div',undefined,'grid');g.append(metric('Fact rows',fmt(s.totals.fact_rows),'Global unique canonical keys'),metric('Minute mart rows',fmt(s.totals.minute_rows),'All partitions independently reconciled'),metric('Daily mart rows',fmt(s.totals.daily_rows),'Three symbol/date partitions'));p.append(g,table(['Symbol','UTC date','Input','Fact rows','Minute rows','Source SHA-256'],s.partitions.map(x=>[x.symbol,x.source_date,fmt(x.input_rows),fmt(x.output_rows),fmt(x.minute_rows),x.sha256])),runLink(s));content.append(p);}else if(page==='Reliability'){const p=panel('Partition refresh and release isolation',s.scope);p.append(table(['Historical check','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])));const f=s.correction_fixture;if(f){p.append(el('h3','Isolated synthetic correction fixture'),el('p','This fixture is not an actual exchange correction.','sub'),table(['Metric','Before','After'],[['Target fact rows',f.refresh.old_rows,f.refresh.new_rows],['Target minute rows',f.refresh.old_minute_rows,f.refresh.new_minute_rows]]),table(['Fixture check','Result'],Object.entries(f.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])));}p.append(runLink(s));content.append(p);}else if(page==='Performance'){const p=panel('Multi-partition dbt build timings','Actual dbt builds with tests; includes command overhead. Different data volumes; not a controlled speed comparison.');p.append(table(['Phase','Symbol','UTC date','Seconds','Models','Tests'],s.builds.map(x=>[x.phase,x.symbol,x.source_date,fmt(x.seconds),x.models_passed,x.tests_passed])),runLink(s));content.append(p);}}
function cdcEvidence(page){const s=latest('cdc_runs');if(!s)return;if(page==='Pipelines'||page==='Data Platform'){const p=panel('PostgreSQL WAL change data capture','Synthetic mutable table · real PostgreSQL, Debezium, Kafka and SQLite · not historical market data.');p.append(table(['Snapshot reads','Inserts','Updates','Deletes','Tombstones','Final rows'],[[s.sink.operations.r,s.sink.operations.c,s.sink.operations.u,s.sink.operations.d,s.sink.operations.t,s.final_rows]]));p.append(table(['Phase','Seconds','Next offset','State rows'],s.phases.map(x=>[x.name,fmt(x.seconds),x.next_offset,x.state_rows])));p.append(runLink(s));content.append(p);}else if(page==='Reliability'){const p=panel('CDC connector and sink recovery',s.scope);p.append(table(['Check','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])));p.append(table(['Source only','Sink only','Offset replays','Logical duplicates'],[[s.source_only,s.sink_only,s.sink.offset_replays,s.sink.logical_duplicates]]),runLink(s));content.append(p);}else if(page==='Performance'){const p=panel('CDC controlled restart interval','Stop, offline writes, startup and catch-up; not production event latency.');p.append(table(['Phase','Seconds'],s.phases.map(x=>[x.name,fmt(x.seconds)])),runLink(s));content.append(p);}}
function downstreamEvidence(page){const s=latest('cdc_downstream_runs');if(!s)return;if(page==='Data Platform'||page==='Pipelines'){const p=panel('CDC downstream materialization','Actual Debezium messages · controlled synthetic database · Spark / Iceberg / ClickHouse.');p.append(table(['Engine','Current rows','Differences from PostgreSQL'],Object.entries(s.final_rows).map(([k,v])=>[k,fmt(v),k==='postgres'?'Reference':fmt(s.state_differences[k])])));p.append(table(['Microbatch','Start offset','End offset','Records'],s.batches.map(x=>[x.batch_id,x.start_offset,x.end_offset,x.records])),runLink(s));content.append(p);}else if(page==='Reliability'){const p=panel('CDC cross-sink checkpoint recovery',s.scope);p.append(table(['Validation','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])));p.append(table(['Failed batch','Replayed records','Same query ID','Duplicate version writes'],[[s.recovery.failed_batch_id,s.sqlite_offset_replays,s.recovery.same_query_id?'Yes':'No',s.clickhouse_duplicate_version_rows]]),runLink(s));content.append(p);}else if(page==='Performance'){const p=panel('CDC downstream recovery interval','Same Spark checkpoint retry through remaining bounded records; not a production recovery SLA.');p.append(table(['Metric','Value'],[['Recovery seconds',fmt(s.recovery.seconds)],['Source records',fmt(s.source_records)],['ClickHouse rows submitted',fmt(s.clickhouse_rows_written)]]),runLink(s));content.append(p);}}
function observabilityEvidence(page){const s=latest('observability_runs');if(!s)return;const p=s.profile;if(page==='Data Platform'||page==='Architecture'){const q=panel('Runtime OpenLineage dataset lineage','Received SDK events from actual instrumented jobs; not a static target architecture.');q.append(table(['Input dataset','Job','Output dataset'],s.lineage.edges.map(x=>[x.input,x.job,x.output])));const chain=el('div',undefined,'architecture');for(const [i,x] of s.lineage.edges.slice().sort((a,b)=>['ingest','normalize','profile','publish'].indexOf(a.job)-['ingest','normalize','profile','publish'].indexOf(b.job)).entries()){if(i===0)chain.append(el('div',x.input,'arch-node'));chain.append(el('div','↓ '+x.job,'arch-arrow'),el('div',x.output,'arch-node'));}q.append(chain,el('h3','Observed Silver schema'),table(['Field','Arrow type','Null rows'],p.schema_fields.map(([k,t])=>[k,t,p.null_counts[k]])),runLink(s));content.append(q);}else if(page==='Reliability'){const q=panel('Independent Silver data quality','Full bounded historical partition scan. Fault incidents below are isolated synthetic tests.');q.append(table(['Rule','Result'],Object.entries(p.checks).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])));q.append(el('h3','Synthetic incident register'),table(['Scenario','Failed rules','Prior release'],Object.entries(s.incidents).map(([k,v])=>[k.replaceAll('_',' '),v.failed_rules.join(', '),v.prior_release_preserved?'Preserved':'Changed'])),runLink(s));content.append(q);}else if(page==='Pipelines'||page==='Performance'){const q=panel('Observed job lifecycle and coverage','Historical batch; event-time day-end gap is not live freshness.');q.append(table(['Metric','Value'],[['Rows scanned',fmt(p.rows)],['Distinct keys',fmt(p.distinct_keys)],['Profile seconds',fmt(p.seconds)],['Day-end gap (microseconds)',fmt(p.end_of_day_gap_us)],['OpenLineage events',fmt(s.lineage.events)]]));q.append(table(['Job','Outcome','Started UTC','Completed UTC'],s.lineage.runs.map(x=>[x.job,x.status,x.started_at,x.completed_at])),runLink(s));content.append(q);}}
function storageBenchmarkEvidence(page){const s=latest('storage_benchmark_runs');if(!s||page!=='Performance')return;const p=panel('Controlled Parquet storage benchmark',s.scope);p.append(table(['Scale rows','Codec','Group size','File MiB','Candidate groups','Post-filter ms','Pushdown ms'],s.scales.flatMap(x=>x.layouts.map(v=>[fmt(x.rows),v.codec,fmt(v.row_group_size),fmt(v.file_bytes/1048576),v.eligible_row_groups+'/'+v.row_groups,fmt(v.queries.post_filter.median_wall_seconds*1000),fmt(v.queries.predicate_pushdown.median_wall_seconds*1000)]))));p.append(el('h3','Write and CPU cost'),table(['Scale rows','Codec','Group size','Write ms','Post-filter CPU ms','Pushdown CPU ms'],s.scales.flatMap(x=>x.layouts.map(v=>[fmt(x.rows),v.codec,fmt(v.row_group_size),fmt(v.write.wall_seconds*1000),fmt(v.queries.post_filter.median_cpu_seconds*1000),fmt(v.queries.predicate_pushdown.median_cpu_seconds*1000)]))));p.append(el('p','Whole-process peak RSS: '+fmt(s.environment.process_peak_rss_kib/1024)+' MiB · '+s.trials_per_query+' timed trials per query/layout · exact typed result parity.','sub'),runLink(s));content.append(p);}
function objectStorageEvidence(page){const s=latest('object_storage_runs');if(!s)return;if(page==='Data Platform'||page==='Architecture'){const p=panel('S3-compatible object storage',s.scope);p.append(table(['Object','Bytes','SHA-256'],Object.entries(s.objects).map(([k,v])=>[k,fmt(v.bytes),v.sha256])));p.append(labeledId('Content-addressed manifest:',s.manifest_sha256),runLink(s));content.append(p);}else if(page==='Reliability'){const p=panel('Conditional object publication and recovery','Actual S3-compatible API; isolated synthetic correction and rejected stale writer.');p.append(table(['Validation','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])),runLink(s));content.append(p);}}
function remoteLakehouseEvidence(page){
  const s=latest('remote_lakehouse_runs');if(!s||!['Architecture','Data Platform','Reliability'].includes(page))return;
  const p=panel('Direct object-store lakehouse',s.scope);
  const g=el('div',undefined,'grid outcomes');
  g.append(metric('Canonical rows',fmt(s.output_rows),'Same historical source; not additional unique events'),
      metric('Exact parity',Object.values(s.parity).filter(x=>x.status==='passed').length+'/'+Object.keys(s.parity).length,'Bidirectional multiset comparisons'),
      metric('Remote data files',fmt(s.objects.data.files),'Referenced active data files'));
  p.append(g,table(['Snapshot operation','Snapshot ID','Rows'],[['Initial',s.snapshots.initial,fmt(s.snapshot_rows.initial)],['Append',s.snapshots.appended,fmt(s.snapshot_rows.appended)],['Rollback',s.snapshots.rolled_back,fmt(s.snapshot_rows.rolled_back)],['Restore',s.snapshots.restored,fmt(s.snapshot_rows.restored)]]),
    table(['Remote object kind','Files','Bytes'],Object.entries(s.objects).map(([k,v])=>[k,fmt(v.files),fmt(v.bytes)])),
    table(['Validation','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])),runLink(s));
  content.append(p);
}
function maintenanceEvidence(page){
  const s=latest('lakehouse_maintenance_runs');if(!s||!['Performance','Data Platform','Reliability'].includes(page))return;
  const p=panel('Iceberg maintenance and conflict recovery',s.scope);
  const a=s.pruning,b=s.lifecycle,c=s.conflicts;
  const g=el('div',undefined,'grid');
  g.append(metric('Planned files',fmt(a.all_files)+' → '+fmt(a.candidate_files),'Synthetic partition pruning; not physical I/O'),
    metric('Retained snapshots',fmt(b.snapshots_before)+' → '+fmt(b.snapshots_after),'Explicit old snapshot expiration'),
    metric('Recovered rows',fmt(c.recovered_rows),'Winning append preserved after stale overwrite rejection'));
  p.append(g,table(['Validation','Observed result'],[
    ['Filtered rows',fmt(a.matched_rows)+' / '+fmt(a.rows)],
    ['Pruning multiset difference',fmt(a.parity.only_expected+a.parity.only_filtered)],
    ['Orphan candidates / removed',fmt(b.orphan_candidates)+' / '+fmt(b.orphans_removed)],
    ['Active files preserved',b.active_files_preserved?'Passed':'Failed'],
    ['Active row difference',fmt(b.active_parity.only_actual+b.active_parity.only_expected)],
    ['Stale overwrite rejected',c.conflict_rejected?'Passed':'Failed'],
    ['Winner preserved',c.winner_preserved?'Passed':'Failed'],
    ['Recovered multiset difference',fmt(c.parity.only_actual+c.parity.only_expected)]
  ]),repoLink('Pruning runbook','blob/main/docs/RELIABILITY.md#pruning'),el('span',' · '),repoLink('Lifecycle runbook','blob/main/docs/RELIABILITY.md#lifecycle'),el('span',' · '),repoLink('Conflict runbook','blob/main/docs/RELIABILITY.md#lakehouse_maintenance'),runLink(s));
  content.append(p);
}
function servingEvidence(page){
  const s=latest('trino_serving_runs');if(!s||!['Data Platform','Architecture','Reliability'].includes(page))return;
  const p=panel('Trino federation and semantic parity',s.scope);
  const g=el('div',undefined,'grid');
  g.append(metric('Current rows',fmt(s.current_rows),'Historical aggregate trade events'),metric('Federated rows',fmt(s.federated_rows),'Complete synthetic dimension join'),metric('Sample mismatches',fmt(s.sample_mismatches)+' / '+fmt(s.sample_rows),'Bounded ordered row sample'));
  p.append(g,table(['Maker flag','Aggregate trade events','Distinct IDs','Base quantity','Min price','Max price'],s.semantic_groups.current.map(x=>[String(x.buyer_is_maker),fmt(x.aggregate_trade_count),fmt(x.distinct_aggregate_trade_ids),x.base_quantity,x.min_price,x.max_price])),
    labeledId('Contract SHA-256:',s.semantic_contract_sha256),table(['Validation','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])),repoLink('Serving runbook','blob/main/docs/DATA_PLATFORM.md#trino_serving'),el('span',' · '),runLink(s));
  content.append(p);
}
function flinkEventTimeEvidence(page){
  const s=latest('flink_event_time_runs');if(!s||!['Pipelines','Reliability','Data Platform'].includes(page))return;
  const p=panel('Flink event-time and late data',s.scope);
  const g=el('div',undefined,'grid');
  g.append(metric('Accepted events',fmt(s.accepted_rows)+' / '+fmt(s.input_rows),'Synthetic ordered-arrival fixture'),metric('Window revisions',fmt(s.window_revisions),'Allowed-late re-firing'),metric('Expired late events',fmt(s.late_rows),'Real side output'));
  p.append(g,table(['Parameter','Observed configuration'],[['Window (ms)',fmt(s.window_ms)],['Out-of-order (ms)',fmt(s.out_of_order_ms)],['Allowed lateness (ms)',fmt(s.allowed_lateness_ms)],['Final windows',fmt(s.final_windows)],['Input / accepted / late quantity units',[s.input_quantity_units,s.accepted_quantity_units,s.late_quantity_units].map(fmt).join(' / ')]]),table(['Output','Key','Window start / event time (ms)','Count / event ID','Quantity units'],s.observed_outputs.map(x=>{const [type,key,a,b,q]=x.split('|');return type==='W'?['Window update',key,a,b,q]:type==='L'?['Expired event',key,b,a,q]:['Raw',key,a,b,q];})),el('p','Window updates: window start and cumulative count. Expired events: event timestamp and fixture ID.','sub'),table(['Validation','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])),repoLink('Flink runbook','blob/main/docs/PIPELINES.md#flink_event_time'),el('span',' · '),runLink(s));
  content.append(p);
}
function flinkRecoveryEvidence(page){
  const s=latest('flink_recovery_runs');if(!s||!['Pipelines','Reliability','Data Platform'].includes(page))return;
  const p=panel('Flink checkpoint and keyed-state recovery',s.scope);
  const g=el('div',undefined,'grid');
  g.append(metric('Restored offset',fmt(s.restored_offset),'Completed source prefix'),metric('Recovered events',fmt(s.recovered_rows)+' / '+fmt(s.input_rows),'Final keyed-state parity'),metric('Task restarts',fmt(s.restart_attempt),'Injected failure after checkpoint'));
  p.append(g,table(['Key','Rows','Quantity units','Last ID'],Object.entries(s.keyed_results).map(([k,v])=>[k,fmt(v.rows),fmt(v.quantity_units),fmt(v.last_id)])),table(['Validation','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])),repoLink('Recovery runbook','blob/main/docs/RELIABILITY.md#flink_recovery'),el('span',' · '),runLink(s));
  content.append(p);
}
function flinkKafkaEvidence(page){
  const s=latest('flink_kafka_runs');if(!s||!['Pipelines','Reliability','Data Platform'].includes(page))return;
  const p=panel('Flink KafkaSource offset replay',s.scope);
  const g=el('div',undefined,'grid');
  g.append(metric('Full replay',fmt(s.full_rows),'Explicit offsets 0 to 6 (exclusive)'),metric('Suffix replay',fmt(s.suffix_rows),'Explicit offsets 3 to 6 (exclusive)'),metric('Partitions',fmt(Object.keys(s.partition_rows).length),'Actual broker offsets'));
  p.append(g,table(['Partition','Rows','End offset'],Object.entries(s.partition_rows).map(([k,v])=>[k,fmt(v),fmt(s.broker_end_offsets[k])])),table(['Validation','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])),repoLink('KafkaSource runbook','blob/main/docs/PIPELINES.md#flink_kafka'),el('span',' · '),runLink(s));
  content.append(p);
}
function terraformEvidence(page){
  const s=latest('terraform_lifecycle_runs');if(!s||!['Pipelines','Reliability','Data Platform'].includes(page))return;
  const p=panel('Terraform infrastructure lifecycle',s.scope),g=el('div',undefined,'grid');
  g.append(metric('Managed resources',fmt(s.state_after_apply.length),'Saved create plan'),metric('Repeat plan exit code',fmt(s.second_plan_exit_code),'Zero changes'),metric('Remaining state resources',fmt(s.state_after_destroy.length),'Verified destroy'));
  p.append(g,table(['Validation','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])),repoLink('Terraform runbook','blob/main/docs/PLATFORM_ENGINEERING.md#terraform_lifecycle'),runLink(s));content.append(p);
}
function partitionRecoveryEvidence(page){
  const s=latest('partition_recovery_runs');if(!s||!['Pipelines','Reliability','Data Platform'].includes(page))return;
  const p=panel('Multi-partition cross-engine recovery',s.scope),g=el('div',undefined,'grid');
  g.append(metric('Partitions',fmt(Object.keys(s.partition_counts).length),'Date and symbol'),metric('Corrected rows',fmt(s.corrected_rows),'Scoped dynamic overwrite'),metric('Retained snapshots',fmt(Object.keys(s.snapshots).length),'Spark and Trino time travel'));
  p.append(g,table(['Partition','Rows'],Object.entries(s.partition_counts).map(([k,v])=>[k,fmt(v)])),table(['Validation','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])),repoLink('Recovery runbook','blob/main/docs/RELIABILITY.md#partition_recovery'),runLink(s));content.append(p);
}
function targetedCompactionEvidence(page){
  const s=latest('targeted_compaction_runs');if(!s||!['Pipelines','Reliability','Data Platform','Performance'].includes(page))return;
  const p=panel('Iceberg targeted compaction',s.scope),g=el('div',undefined,'grid'),f=s.file_summary;
  g.append(metric('Target files',f.target_before+' → '+f.target_after,'Selected partition'),metric('Total files',f.before_files+' → '+f.after_files,'All six partitions'),metric('Rewrite seconds',fmt(s.rewrite_seconds),'Observed synthetic run'));
  p.append(g,table(['State','Files','Bytes'],[['Before',fmt(f.before_files),fmt(f.before_bytes)],['After',fmt(f.after_files),fmt(f.after_bytes)]]),table(['Validation','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])),repoLink('Compaction runbook','blob/main/docs/DATA_PLATFORM.md#targeted_compaction'),runLink(s));content.append(p);
}
function snapshotRecoveryEvidence(page){
  const s=latest('snapshot_recovery_runs');if(!s||!['Pipelines','Reliability','Data Platform'].includes(page))return;
  const p=panel('Iceberg main snapshot recovery',s.scope);
  p.append(table(['Phase','Snapshot ID','Read seconds','Attempts'],['corrected','rolled_back','restored'].map(k=>{const v=s.phases[k];return [k.replaceAll('_',' '),v.snapshot_id,fmt(v.visibility_seconds),fmt(v.visibility_attempts)];})),table(['Validation','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])),repoLink('Snapshot recovery runbook','blob/main/docs/RELIABILITY.md#snapshot_recovery'),runLink(s));content.append(p);
}
function evidenceApiEvidence(page){
  const s=latest('evidence_api_runs');if(!s||!['Pipelines','Reliability','Developer Hub'].includes(page))return;
  const p=panel('Read-only evidence API',s.scope),g=el('div',undefined,'grid');
  g.append(metric('Capabilities served',fmt(s.capability_count),'Snapshot '+s.target_version),metric('Observed requests',fmt(s.requests_total),'Completed synthetic test requests'));
  p.append(g,table(['HTTP status','Requests'],Object.entries(s.status_counts).map(([k,v])=>[k,fmt(v)])),table(['Validation','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])),repoLink('API runbook','blob/main/docs/PLATFORM_ENGINEERING.md#evidence_api'),runLink(s));content.append(p);
}
function sourceAdapterEvidence(page){
  const s=latest('source_adapters_runs');if(!s||!['Pipelines','Reliability','Data Platform'].includes(page))return;
  const p=panel('Multi-source adapters and quarantine',s.scope),g=el('div',undefined,'grid');
  g.append(metric('Published rows',fmt(s.published_rows),'Typed local Parquet'),metric('Rejected batches',fmt(s.rejected_batches),'Previous generation preserved'),metric('Shared source IDs',fmt(s.cross_source_shared_ids),'Independent source-scoped keys'));
  p.append(g,table(['Source','Input','Accepted','Duplicates','Rejected'],Object.entries(s.source_counts).map(([k,v])=>[k,fmt(v.input),fmt(v.accepted),fmt(v.duplicates),fmt(v.rejected)])),table(['Validation','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])),repoLink('Source adapters runbook','blob/main/docs/PIPELINES.md#source_adapters'),runLink(s));content.append(p);
}
function apiContainerEvidence(page){
  const s=latest('api_container_runs');if(!s||!['Pipelines','Reliability','Developer Hub'].includes(page))return;
  const p=panel('Isolated API container deployment',s.scope),g=el('div',undefined,'grid');
  g.append(metric('Capabilities served',fmt(s.capability_count),'Validated snapshot'),metric('Container UID',fmt(s.observed.first.uid),'Non-root runtime'),metric('Memory limit','512 MiB','Declared Docker limit'));
  p.append(g,table(['Instance','Health','Network','HTTP 405'],Object.entries(s.observed).map(([k,v])=>[k,v.health,v.configuration.network_mode,fmt(v.status_counts['405']||0)])),table(['Validation','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])),repoLink('Container runbook','blob/main/docs/PLATFORM_ENGINEERING.md#api_container'),runLink(s));content.append(p);
}
function controlAcceptanceEvidence(page){
  const s=latest('control_acceptance_runs');if(!s||!['Pipelines','Reliability','Developer Hub'].includes(page))return;
  const p=panel('Bounded control plane and audited execution',s.scope),g=el('div',undefined,'grid');
  g.append(metric('Completed tasks',fmt(Object.values(s.recovery.tasks).filter(v=>v.state==='succeeded').length),'Durable SQLite execution'),metric('Retried tasks',fmt(Object.values(s.recovery.tasks).filter(v=>v.attempts>1).length),'Lease expired and task reclaimed'),metric('Denied requests',fmt(s.audit.denied_without_state),'No execution state created'),metric('Audit records',fmt(s.audit.audit.length),'Hash-linked local records'));
  p.append(g,table(['Task','State','Attempts'],Object.entries(s.recovery.tasks).map(([k,v])=>[k,v.state,fmt(v.attempts)])),table(['Joint validation','Result'],Object.entries(s.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])),repoLink('Acceptance and release guide','blob/main/docs/PLATFORM_ENGINEERING.md#control_acceptance'),runLink(s));content.append(p);
}
function governanceEvidence(page){const s=snapshot?.governance_catalog;if(!s||!['Data Platform','Developer Hub'].includes(page))return;const p=panel('Evidence-backed dataset catalog',s.scope);p.append(table(['Dataset','Layer','Classification','Steward role'],s.datasets.map(x=>[x.name,x.layer,x.classification,x.steward])),el('p','Silver rows profiled: '+fmt(s.datasets.find(x=>x.layer==='Silver')?.observed_rows),'sub'));p.append(el('h3','Declared publication policy'),table(['Dataset','Upstream','Downstream','Retention intent','Publication'],s.datasets.map(x=>[x.name,x.upstream.join(', ')||'—',x.downstream.join(', ')||'—',x.retention,x.publication])));p.append(labeledId('Silver contract '+s.contract_version+' · schema SHA-256:',s.schema_sha256),repoLink('Governance and compatibility policy','blob/main/docs/RELIABILITY.md#governance'),runLink(snapshot.observability_runs.find(x=>x.run_id===s.source_run_id)||{}));content.append(p);}
function dataPlatformSummary(){
 const i=latest('iceberg_runs'),t=latest('targeted_compaction_runs'),b=latest('backfill_runs'),w=supplementalReports.warehouse;
 if(!i||!t||!b)return;
 const p=panel('Verified storage and modeling outcomes','Historical rewrite, targeted maintenance and warehouse reconstruction.'),g=el('div',undefined,'grid outcomes');
 g.append(metric('Iceberg active files',i.compaction.before.reduce((n,x)=>n+x.files,0)+' → '+i.compaction.after.reduce((n,x)=>n+x.files,0),'Historical compaction; exact row parity'),metric('Target partition files',t.file_summary.target_before+' → '+t.file_summary.target_after,'Other partitions preserved'),metric('Warehouse backfill',fmt(b.totals.fact_rows),'Three symbol/date partitions'));
 if(w?.validation.incremental_full_parity)g.append(metric('Incremental / full Gold','Exact parity','Matching canonical hashes in warehouse experiment'));
 p.append(g);content.append(p);
}
function comparison(title,detail,values,unit){
 const p=panel(title,detail),max=Math.max(...values.map(x=>x[1]));
 for(const [name,value] of values){const row=el('div',undefined,'comparison-row'),label=el('div',undefined,'comparison-label'),track=el('div',undefined,'comparison-track'),bar=el('div',undefined,'comparison-bar');label.append(el('span',name),el('strong',fmt(value)+' '+unit));bar.style.width=(max>0?value/max*100:0)+'%';track.append(bar);row.append(label,track);p.append(row);}return p;
}
function performanceSummary(){
 const w=latest('warehouse_runs'),i=latest('iceberg_runs'),t=latest('targeted_compaction_runs'),g=el('div',undefined,'comparison-grid');
 const b=w.benchmark.strategies;g.append(comparison('Iceberg active data files','Historical binpack rewrite; exact canonical parity.',[['Before',i.compaction.before.reduce((n,v)=>n+v.files,0)],['After',i.compaction.after.reduce((n,v)=>n+v.files,0)]],'files'),comparison('Targeted partition compaction','Selected partition; preserved file identities.',[['Before',t.file_summary.target_before],['After',t.file_summary.target_after]],'files'),comparison('Equivalent ClickHouse aggregation','Local exploratory benchmark · median of three trials.',[['Fact scan',b.fact_scan.median_seconds*1000],['Minute mart',b.minute_mart.median_seconds*1000]],'ms'));content.append(g);
}
function failureStories(){
 const c=latest('cdc_downstream_runs'),o=latest('observability_runs');
 const section=panel('Failure stories','Two reviewed executions, from the injected fault to the observed result. Timelines show event order, not elapsed time unless a duration was recorded.');
 section.id='failure-stories';
 const cdc=el('section',undefined,'story-case'),cr=c.recovery;
 cdc.append(el('h3','CDC: recovering from a partial sink write'),scopeTags(scopeFor('cdc_downstream')[1]),
  el('p','A checkpointed microbatch was interrupted between two storage engines. The retry had to reconcile both sinks without changing the logical source state.','sub'),
  storySteps('CDC downstream recovery timeline',[
    ['Capture and checkpoint','The reviewed execution consumed '+fmt(c.consumed_offsets)+' source records; the failing batch was '+fmt(cr.failed_batch_id)+' ('+fmt(cr.failed_batch_records)+' records).'],
    ['Inject the fault','Iceberg committed before ClickHouse write. Missing checkpoint commit at failure: '+(cr.checkpoint_commit_missing_at_failure?'yes':'no')+'.'],
    ['Retry the batch','Same query ID: '+(cr.same_query_id?'yes':'no')+'; replay attempts: '+fmt(cr.replayed_batch_attempts)+'; checkpoint committed after retry: '+(cr.checkpoint_commit_present_after_retry?'yes':'no')+'.'],
    ['Reconcile all states',Object.entries(c.final_rows).map(([k,v])=>k+': '+fmt(v)+' rows').join(' · ')+'. State differences: '+Object.entries(c.state_differences).map(([k,v])=>k+': '+fmt(v)).join(' · ')+'.']
  ]),scopeLimits(scopeFor('cdc_downstream')[2]),runLink(c));
 const quality=el('section',undefined,'story-case'),incident=o.incidents.duplicate_key,publish=o.lineage.runs.find(x=>x.job==='publish'),fault=o.lineage.runs.find(x=>x.job==='fault.duplicate_key');
 quality.append(el('h3','Data quality: protecting the previous publication'),scopeTags(scopeFor('observability')[1]),
  el('p','An isolated duplicate-key fixture challenges a quality gate after the historical partition has been profiled and published.','sub'),
  storySteps('Fail-closed quality publication timeline',[
    ['Publish the valid partition',fmt(o.profile.rows)+' profiled rows; '+Object.values(o.profile.checks).filter(Boolean).length+'/'+Object.keys(o.profile.checks).length+' checks passed. Publish job: '+publish.status+'.'],
    ['Inject duplicate input','Expected rule: '+incident.expected_rule.replaceAll('_',' ')+'.'],
    ['Reject the candidate','Failed rules: '+incident.failed_rules.map(x=>x.replaceAll('_',' ')).join(', ')+'. Lineage status: '+fault.status+'; output datasets: '+fmt(fault.outputs.length)+'.'],
    ['Verify the previous record','Prior release preserved: '+(incident.prior_release_preserved?'yes':'no')+'. '+fmt(Object.values(o.incidents).filter(x=>x.prior_release_preserved).length)+'/'+fmt(Object.keys(o.incidents).length)+' isolated fault profiles preserved their prior release record.']
  ]),scopeLimits(scopeFor('observability')[2]),runLink(o));
 section.append(cdc,quality);content.append(section);
}
function recoverySummary(){
 const r=latest('control_acceptance_runs').recovery,p=panel('Worker recovery sequence','A worker was interrupted while processing a synthetic input validation task.');
 const events=r.events.filter(e=>e.name==='validate_inputs'),labels={claimed:'Task claimed',expired:'Lease expired',succeeded:'Task completed'};
 p.append(storySteps('Worker recovery sequence',events.map(e=>[labels[e.event]||e.event,'Attempt '+e.attempt+(e.event==='expired'?' · worker exit code '+r.worker_exit_code:e.event==='succeeded'?' · task output persisted':'')])));
 p.append(el('p','Verification: stale completion '+(r.stale_completion_rejected?'rejected':'not rejected')+'; '+Object.values(r.validation).filter(Boolean).length+'/'+Object.keys(r.validation).length+' recovery checks passed.','sub'));content.append(p);
 const s=latest('stream_runs'),k=panel('Kafka checkpoint recovery','Historical replay with a sink-commit interruption.');k.append(kafkaTimeline(s));content.append(k);
}

const scopeVocabulary=Object.freeze({Historical:'Uses recorded historical source data.',Synthetic:'Uses controlled test fixtures.', 'Single-host':'Runs on one host or local runner.',Bounded:'Uses a fixed input or execution window.',Modeled:'Calculated from stated assumptions rather than measured.'});
const scopeByFunction=Object.freeze({
 "partitionEvidence": [
  "ingestion",
  [
   "Historical",
   "Single-host",
   "Bounded"
  ],
  "One historical source partition, verified archive and typed canonical rows."
 ],
 "sparkEvidence": [
  "spark",
  [
   "Historical",
   "Single-host",
   "Bounded"
  ],
  "Local-mode Spark. Three timed repetitions after one warm-up; OS/JVM caches and execution order uncontrolled. Exact canonical parity excludes operational metadata."
 ],
 "streamEvidence": [
  "streaming",
  [
   "Historical",
   "Single-host",
   "Bounded"
  ],
  "One broker and local Spark. Producer acknowledgement throughput and finite catch-up are different from end-to-end latency."
 ],
 "warehouseEvidence": [
  "warehouse",
  [
   "Historical",
   "Single-host",
   "Bounded"
  ],
  "One nonempty partition; exact decimal Gold parity and identical-source rerun. Cross-table atomic publication is outside this experiment. Cache and query order are uncontrolled."
 ],
 "icebergEvidence": [
  "iceberg",
  [
   "Historical",
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "Ephemeral HadoopCatalog; correction changes synthetic metadata only. File count reduction is observed, not assumed. Object-store concurrency and distributed durability are outside this experiment."
 ],
 "reliabilityEvidence": [
  "orchestration",
  [
   "Historical",
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "Sequential Airflow tasks reuse verified local Silver; independent engines are checked against common source identity. Streaming uses a sample; fault archives are isolated. No cross-engine transaction."
 ],
 "backfillEvidence": [
  "backfill",
  [
   "Historical",
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "Three symbol/date partitions and exact typed payload equality. A controlled post-fact exception isolates the validated evidence record, not concurrent warehouse readers. Historical refresh uses unchanged source; corrections use fixtures."
 ],
 "cdcEvidence": [
  "cdc",
  [
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "One Kafka topic/partition and graceful Connect stop/start; durable SQLite offset replay. Cross-partition ordering and historical market corrections are outside scope."
 ],
 "downstreamEvidence": [
  "cdc_downstream",
  [
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "Single-partition microbatches; Iceberg physical deletes and ClickHouse versioned logical deletes. Failure after Iceberg commit before ClickHouse write. No cross-sink atomicity, arbitrary out-of-order input or process crash."
 ],
 "observabilityEvidence": [
  "observability",
  [
   "Historical",
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "Instrumented Python jobs and an independent bounded Parquet scan. Six isolated fault profiles. No automatic Airflow/Spark/dbt instrumentation, Marquez or cross-system atomicity. Historical event-time coverage is not a freshness measurement."
 ],
 "storageBenchmarkEvidence": [
  "storage_benchmark",
  [
   "Historical",
   "Single-host",
   "Bounded"
  ],
  "Four-column sorted projection, nested prefix scales, four codec/row-group layouts; exact ordered payload and predicate parity. One warm-up, three interleaved seeded trials, warm/mixed OS cache with no flush. Eligible row groups are metadata, not disk I/O. Peak RSS is whole-process high water, not per-query memory."
 ],
 "objectStorageEvidence": [
  "object_storage",
  [
   "Historical",
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "Single-node Silo uses actual S3 conditional PUT and SHA-256 round trips; historical bytes unchanged. Corrections, stale writes and corruption are synthetic. No AWS deployment, enforced bucket-policy immutability, multi-object atomicity or distributed durability."
 ],
 "remoteLakehouseEvidence": [
  "remote_lakehouse",
  [
   "Historical",
   "Single-host",
   "Bounded"
  ],
  "Spark S3A reads; Iceberg S3FileIO and PostgreSQL JDBC catalog. Exact canonical multiset parity. New SparkSession, not process/service restart; sequential rollback/restore. No concurrent writers, distributed durability or AWS deployment. Inventory counts active referenced data and metadata-log files, not the entire bucket."
 ],
 "maintenanceEvidence": [
  "lakehouse_maintenance",
  [
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "Three isolated experiments in one S3/JDBC/Spark runtime. No historical rows, latency benchmark, enforced deletion policy or multi-node stress test."
 ],
 "servingEvidence": [
  "trino_serving",
  [
   "Historical",
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "One historical symbol/day and a two-row synthetic PostgreSQL dimension. Daily grouped counts, quantities and price extrema plus 128 ordered rows on five fields, rather than full historical row-level parity. No persistent infrastructure."
 ],
 "flinkEventTimeEvidence": [
  "flink_event_time",
  [
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "Eight ordered arrivals, parallelism one, explicit event-driven watermarks and integer quantity units. Allowed-late re-firing and side output are measured. No Kafka or checkpoint restart."
 ],
 "flinkRecoveryEvidence": [
  "flink_recovery",
  [
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "One local failure after a four-event prefix checkpoint; one permitted restart and local filesystem state. No speculative post-checkpoint replay, Kafka offsets, process/host loss or transactional external sink."
 ],
 "flinkKafkaEvidence": [
  "flink_kafka",
  [
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "Two fresh jobs use explicit Kafka offset ranges, not restored Kafka checkpoints. No transactional Kafka sink."
 ],
 "terraformEvidence": [
  "terraform_lifecycle",
  [
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "Local Docker provider; actual probes, repeat plan and destroy. Images retained in cache. No cloud account, remote state, high availability, production networking or cloud deployment."
 ],
 "partitionRecoveryEvidence": [
  "partition_recovery",
  [
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "Six date/symbol fixture partitions; seven-field multiset parity. One dynamic overwrite preserves other partitions and the initial snapshot. No cross-engine transaction."
 ],
 "targetedCompactionEvidence": [
  "targeted_compaction",
  [
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "24-row fixture with four append batches; selected partition only. Exact file identity and seven-field Spark/Trino parity. File sizes and one rewrite duration are observations, not a speedup or throughput measurement."
 ],
 "snapshotRecoveryEvidence": [
  "snapshot_recovery",
  [
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "Six-partition 24-row fixture; actual main pointer rollback and restore. Single-session visibility includes query time and retries; no concurrent-writer experiment."
 ],
 "evidenceApiEvidence": [
  "evidence_api",
  [
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "Loopback API serves allowlisted static metadata; request counters are process-local test traffic, not pipeline success rate or a deployed service."
 ],
 "sourceAdapterEvidence": [
  "source_adapters",
  [
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "Two fixture formats, source-scoped IDs, explicit timestamp units and Decimal(38,18). Invalid/conflicting rows reject the batch. No external exchange connectivity, streaming ingestion, distributed transaction or production quarantine store."
 ],
 "apiContainerEvidence": [
  "api_container",
  [
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "No runtime network or host ports; non-root, read-only filesystem and bounded resources. Internal probes and actual replacement verify readiness and process-local counters. No public hosting, registry or persistent service."
 ],
 "controlAcceptanceEvidence": [
  "control_acceptance",
  [
   "Synthetic",
   "Single-host",
   "Bounded"
  ],
  "SQLite claims, real worker interruption, typed fixture publication and hash-linked audit. No distributed scheduler, authenticated identity, external immutable log or enforceable production resource guarantee."
 ],
 "governanceEvidence": [
  "governance",
  [
   "Historical",
   "Bounded"
  ],
  "Derived metadata catalog from OpenLineage and declared local policy. Steward labels and retention are design declarations, not organizational assignments or enforced IAM, retention or compliance."
 ]
});
function scopeTags(names){const tags=el('span',undefined,'scope-tags');for(const name of names){const b=el('button',name,'scope-tag');b.type='button';b.title=scopeVocabulary[name];b.setAttribute('aria-label',name+': '+scopeVocabulary[name]);b.setAttribute('aria-expanded','false');const tip=el('span',scopeVocabulary[name],'scope-tip');tip.hidden=true;b.addEventListener('click',e=>{e.preventDefault();e.stopPropagation();tip.hidden=!tip.hidden;b.setAttribute('aria-expanded',String(!tip.hidden));});tags.append(b,tip);}return tags;}
function scopeLimits(note){const d=el('details',undefined,'scope-limits');d.append(el('summary','Scope & limits'),el('p',note,'sub'));return d;}
function scopeFor(id){return Object.values(scopeByFunction).find(x=>x[0]===id)||[id,['Bounded'],'See the original execution report for its methodology.'];}
function boundaries(){const p=panel('Boundaries',"Experiments use historical datasets and controlled fixtures on bounded compute. They are not a production service: no live traffic, production SLA, general distributed throughput, availability, durability, recovery-time or exactly-once guarantee. Separate labs do not imply cross-system atomicity; experiment-specific limits are listed with each result.");p.id='boundaries';return p;}
function detailed(fn,page){
 const count=content.children.length;fn(page);for(const node of [...content.children].slice(count)){if(!node.matches('section.panel'))continue;
 const d=el('details',undefined,'experiment'),heading=node.querySelector('h2'),desc=node.querySelector('p.sub'),meta=scopeByFunction[fn.name]||['unknown',['Bounded'],'See the archived report.'];const summary=el('summary');d.id='case-'+fn.name;summary.append(el('span',heading?.textContent||'Experiment details'),scopeTags(meta[1]));heading?.remove();desc?.remove();d.append(summary);
 node.append(scopeLimits(meta[2]));content.insertBefore(d,node);d.append(node);
 }
}
function evidenceRegistry(){
  const wrap=el('div',undefined,'registry'), controls=el('div',undefined,'registry-controls');
  const search=el('input');search.type='search';search.placeholder='Search capabilities or technology';search.setAttribute('aria-label','Search evidence');search.id='evidence-search';
  const mode=el('select');mode.setAttribute('aria-label','Evidence mode');mode.id='evidence-mode';
  const all=el('option','All execution modes');all.value='all';mode.append(all);
  const modes={historical_batch:'Historical batch',historical_replay:'Historical replay',synthetic_cdc:'Synthetic CDC',synthetic_cdc_downstream:'Synthetic CDC downstream',synthetic_lakehouse_maintenance:'Synthetic lakehouse maintenance',synthetic_flink_event_time:'Synthetic Flink event time',synthetic_flink_recovery:'Synthetic Flink recovery',synthetic_flink_kafka:'Synthetic Flink Kafka',synthetic_terraform_lifecycle:'Synthetic Terraform',synthetic_partition_recovery:'Synthetic partition recovery',synthetic_targeted_compaction:'Synthetic targeted compaction',synthetic_snapshot_recovery:'Synthetic snapshot recovery',synthetic_evidence_api:'Synthetic evidence API',synthetic_source_adapters:'Synthetic source adapters',synthetic_api_container:'Synthetic API container',synthetic_control_acceptance:'Synthetic control acceptance'};
  for(const [key,name] of Object.entries(modes)){const opt=el('option',name);opt.value=key;mode.append(opt);}
  controls.append(search,mode);wrap.append(controls);
  const count=el('p',undefined,'sub');count.setAttribute('aria-live','polite');wrap.append(count);
  const results=el('div');wrap.append(results);
  const caps=snapshot?.release_index?.capabilities||[];
  function update(){
    const q=search.value.trim().toLowerCase();
    const rows=caps.filter(x=>(mode.value==='all'||x.mode===mode.value)&&[x.name,x.domain,x.mode,x.run_id,x.workflow_run_id,x.source_commit].join(' ').toLowerCase().includes(q));
    count.textContent=rows.length+' of '+caps.length+' verified capability groups';
    results.replaceChildren();
    if(!rows.length){results.append(el('p','No matching evidence.','sub'));return;}
    results.append(table(['Capability','Execution mode','Completed UTC','Implementation','Evidence'],rows.map(x=>{
      const label=el('div');const link=el('a',x.name);link.href='#evidence-docs/'+x.id;label.append(link,el('small',x.domain,'registry-domain'));
      return [label,modes[x.mode]||x.mode,utcMinute(x.completed_at),repoLink('Runbook','blob/main/'+x.guide),runLink(x)];
    })));
  }
  search.addEventListener('input',update);mode.addEventListener('change',update);update();return wrap;
}
function evidenceDetail(id){
 const cap=snapshot.release_index.capabilities.find(x=>x.id===id);if(!cap){content.append(panel('Evidence not found','Choose a capability from the evidence index.'));return;}
 const p=panel(cap.name,cap.mode.replaceAll('_',' ')+' · '+utcMinute(cap.completed_at));
 const back=el('a','← All evidence');back.href='#evidence-docs';p.append(back);
 const run=snapshot.runs.find(x=>x.run_id===cap.run_id),report=cap.report_key==='etl'?run:snapshot[cap.report_key]?.find(x=>x.run_id===cap.run_id);
 if(!report){p.append(el('p','Report unavailable.'));content.append(p);return;}
 const meta=scopeFor(cap.id);p.append(el('h3','Experiment scope'),scopeTags(meta[1]),scopeLimits(meta[2]),table(['Field','Value'],[['Result',status(cap.status)],['Engine',report.engine||run?.engine||'Airflow / Python'],['Mode',cap.mode],['Completed UTC',cap.completed_at],['Source commit',cap.source_commit],['Workflow run',String(cap.workflow_run_id)]]));
 const checks=report.validation&&typeof report.validation==='object'?Object.entries(report.validation):Array.isArray(report.checks)?report.checks.map(x=>[x.rule,x.status==='passed']):[];
 if(checks.length)p.append(el('h3','Validation'),table(['Check','Result'],checks.map(([k,v])=>[k.replaceAll('_',' '),v===true?'Passed':v===false?'Failed':JSON.stringify(v)])));
 if(cap.id==='control_acceptance'){for(const [name,r] of [['Worker recovery',report.recovery],['Admission and audit',report.audit]])p.append(el('h3',name),table(['Check','Result'],Object.entries(r.validation).map(([k,v])=>[k.replaceAll('_',' '),v?'Passed':'Failed'])));}
 const raw=el('details');raw.append(el('summary','Inspect structured report'),el('pre',JSON.stringify(report,null,2)));p.append(repoLink('Reproduction guide','blob/main/'+cap.guide),el('span',' · '),runLink(cap),raw);content.append(p);
}
const routes={
 'Data Pipelines':{intro:['Batch, streaming and orchestration','Historical data and controlled synthetic sources; independent batch/replay and CDC execution.'],groups:[[partitionEvidence,'Pipelines'],[sparkEvidence,'Pipelines'],[streamEvidence,'Pipelines'],[reliabilityEvidence,'Pipelines'],[backfillEvidence,'Pipelines'],[cdcEvidence,'Pipelines'],[downstreamEvidence,'Pipelines'],[flinkEventTimeEvidence,'Pipelines'],[flinkKafkaEvidence,'Pipelines'],[sourceAdapterEvidence,'Pipelines']]},
 'Data Platform':{intro:['Storage, modeling and serving','Immutable archives, typed Silver, lakehouse snapshots and independently reconciled analytical models.'],groups:[[warehouseEvidence,'Data Platform'],[icebergEvidence,'Data Platform'],[objectStorageEvidence,'Data Platform'],[remoteLakehouseEvidence,'Data Platform'],[servingEvidence,'Data Platform'],[governanceEvidence,'Data Platform']]},
 'Performance':{intro:['Measured engineering comparisons','Controlled local measurements, exact result parity and explicit methodology.'],groups:[[sparkEvidence,'Performance'],[warehouseEvidence,'Performance'],[storageBenchmarkEvidence,'Performance'],[targetedCompactionEvidence,'Performance'],[reliabilityEvidence,'Performance']]},
 'Reliability':{intro:['Quality and recovery','Fail-closed publication, actual interruption and recovery, scoped correction and independent validation.'],groups:[[observabilityEvidence,'Reliability'],[streamEvidence,'Reliability'],[cdcEvidence,'Reliability'],[downstreamEvidence,'Reliability'],[flinkRecoveryEvidence,'Reliability'],[maintenanceEvidence,'Reliability'],[partitionRecoveryEvidence,'Reliability'],[snapshotRecoveryEvidence,'Reliability'],[controlAcceptanceEvidence,'Reliability']]},
 'Platform Engineering':{intro:['Infrastructure and control plane','Supporting tools: local infrastructure, API and task execution.'],groups:[[terraformEvidence,'Data Platform'],[evidenceApiEvidence,'Developer Hub'],[apiContainerEvidence,'Developer Hub']]}
};
function sectionNavigation(page,section){
 const experiments=[...content.querySelectorAll('details.experiment')];if(!experiments.length)return;const index=el('section',undefined,'section-index'),links=el('div',undefined,'section-links');index.append(el('strong','On this page'));
 for(const d of experiments){const link=el('a',d.querySelector(':scope > summary > span').textContent);link.href='#'+slug(page)+'/'+d.id.slice(5);links.append(link);}index.append(links);content.insertBefore(index,experiments[0]);
 if(section){const d=experiments.find(x=>x.id==='case-'+section);if(d){d.open=true;d.scrollIntoView({block:'start'});d.querySelector(':scope > summary').focus({preventScroll:true});}}
}
let supplementalEntries=[], supplementalReports={};
const supplementalTitles={orchestration:'Orchestration in practice',warehouse:'ClickHouse query execution',spark:'Spark execution mechanics',capacity:'Storage and capacity model'};
const supplementalLabels={orchestration:['Historical','Synthetic','Single-host','Bounded'],warehouse:['Historical','Single-host','Bounded'],spark:['Historical','Synthetic','Single-host','Bounded'],capacity:['Modeled']};
function supplementalReportLink(kind,label='Execution report'){
 const a=el('a',label);a.href='/data/supplemental/'+kind+'/report.json';a.target='_blank';a.rel='noopener noreferrer';return a;
}
function supplementalDetails(title,body){const d=el('details',undefined,'supplemental-details');d.append(el('summary',title),body);return d;}
function supplementalCard(kind){
 const entry=supplementalEntries.find(x=>x.kind===kind),r=supplementalReports[kind];
 const p=panel(supplementalTitles[kind],entry?.status==='passed'?'Supplemental record · '+utcMinute(r.completed_at):'Planned · awaiting reviewed execution evidence.');
 p.id='supplemental-'+kind;p.classList.add('supplemental-card');p.append(scopeTags(supplementalLabels[kind]));
 if(!r)return p;
 if(kind==='orchestration'){
  const retry=r.retry,backfill=r.backfill,gate=r.quality_gate,clear=r.clear;
  const g=el('div',undefined,'grid');
  g.append(metric('Retry attempts',fmt(retry.attempts.length),'Observed task attempts'),metric('Historical partitions',fmt(Object.keys(backfill.first).length),'Actual Airflow backfill'),metric('Blocked downstream',gate.task_instances.publish_partition.state.replaceAll('_',' '),'Checksum rejection'));
  p.append(g,el('h3','Retry with backoff'),storySteps('Observed Airflow retry attempts',retry.attempts.map((x,i)=>['Attempt '+x.attempt,x.outcome+' · '+x.started_at+(i?' · observed gap '+fmt(retry.observed_gaps_seconds[i-1])+' s':'')])),
    el('h3','Backfill and partition clear'),table(['UTC date','Rows','Initial content hash','Rerun content hash','After clear'],Object.entries(backfill.first).map(([day,v])=>[day,fmt(v.record.rows),v.record.canonical_sha256,backfill.rerun[day].record.canonical_sha256,clear.after_publications[day].record.canonical_sha256])),
    el('h3','Quality gate'),storySteps('Observed failed publication',[['Operation','Candidate checksum deliberately corrupted.'],['System behavior','Quality task '+gate.task_instances.quality_gate.state+'; downstream '+gate.task_instances.publish_partition.state+'.'],['Correctness','Previous publication record hash unchanged: '+(JSON.stringify(gate.before)===JSON.stringify(gate.after)?'yes':'no')+'.']]));
  const screens=el('div',undefined,'supplemental-screens');
  for(const x of r.screenshots){const f=el('figure'),image=el('img');image.src='/data/supplemental/orchestration/'+x.file;image.alt='Actual Airflow '+x.name+' view for '+x.dag_run_id;image.loading='lazy';image.width=1440;image.height=900;const link=el('a');link.href=image.src;link.target='_blank';link.rel='noopener noreferrer';link.append(image);f.append(link,el('figcaption',x.name+' · Airflow '+r.airflow_version+' · '+x.dag_run_id));screens.append(f);}p.append(el('h3','Airflow UI captures'),screens);
 }else if(kind==='warehouse'){
  const scale=r.scales.at(-1),order=[['Fact scan','fact_scan'],['Minute mart','minute_mart'],['Daily mart','daily_mart']];
  const g=el('div',undefined,'comparison-grid');
  g.append(comparison('Warm mark-cache latency',fmt(scale.fact_rows)+' historical rows · median of three trials.',order.map(([label,key])=>[label,scale.strategies[key].warm_mark.median.query_duration_ms]),'ms'),comparison('Warm mark-cache bytes read','Equivalent query output; actual QueryFinish read bytes.',order.map(([label,key])=>[label,scale.strategies[key].warm_mark.median.read_bytes]),'B'));
  p.append(g,el('p','Preaggregated marts reduce the data read for this query. Build times and cache conditions remain part of the measurement.','sub'));
  const detail=el('div');
  for(const scale of r.scales){
   detail.append(el('h3',fmt(scale.fact_rows)+' historical rows'));
   for(const cache of ['cold_mark','warm_mark']){
    detail.append(el('h4',cache==='cold_mark'?'Cold mark cache':'Warm mark cache'),table(['Strategy','Read rows','Read bytes','Memory bytes','Median ms'],Object.entries(scale.strategies).map(([name,v])=>[name.replaceAll('_',' '),...['read_rows','read_bytes','memory_usage','query_duration_ms'].map(k=>fmt(v[cache].median[k]))])));
   }
   detail.append(supplementalDetails('Table storage (raw trials in execution report)',table(['Table','Rows','Bytes','Parts'],scale.storage.map(x=>[x.table,fmt(x.rows),fmt(x.bytes),fmt(x.parts)]))),supplementalDetails('dbt build times',table(['UTC date','Build','Duration (ms)','Stage load (ms)'],scale.dbt_builds.map(x=>[x.day,x.kind,fmt(x.seconds*1000),fmt(x.stage_load_seconds*1000)]))));
  }
  const pr=r.sorting_key;
  detail.append(el('h3','Sorting key and granule pruning'),table(['Order','Cold read rows / total','Warm read rows / total'],Object.entries(pr.strategies).map(([name,x])=>[name.replaceAll('_',' '),fmt(x.read_ratio.cold_mark*100)+'%',fmt(x.read_ratio.warm_mark*100)+'%'])));
  for(const [name,x] of Object.entries(pr.strategies))detail.append(supplementalDetails('EXPLAIN indexes — '+name,el('pre',x.explain_indexes)));
  detail.append(el('p','Full-refresh duration: '+fmt(r.full_refresh.duration_ms)+' ms; incremental and full Gold hashes match. Batch refresh must complete before validated marts are available.','sub'));

  const expanded=supplementalDetails('Query measurements, storage and pruning',detail);expanded.classList.add('measurement-details');p.append(expanded);
 }else if(kind==='spark'){
  const order=[['Sort merge','sort_merge'],['Broadcast','broadcast'],['Adaptive','adaptive']];
  p.append(comparison('Shuffle read comparison',fmt(r.source.rows)+' historical events joined to a synthetic hour dimension; equivalent output.',order.map(([label,key])=>[label,r.strategies[key].execution.totals.shuffle_read_bytes]),'B'),el('p','Shuffle reduction is specific to this join and its small dimension. Inspect the plans and attributed task counters below.','sub'));
  const detail=el('div');
  detail.append(el('p',fmt(r.source.rows)+' historical events; independently reconciled with the fixed-point oracle.','sub'),
    table(['Strategy','Initial → final Exchange','Shuffle read bytes','Shuffle write bytes','Memory spill bytes','Disk spill bytes','Duration (ms)'],Object.entries(r.strategies).map(([name,x])=>{const e=x.execution,t=e.totals;return [name.replaceAll('_',' '),e.initial_exchange_count+' → '+e.final_exchange_count,fmt(t.shuffle_read_bytes),fmt(t.shuffle_write_bytes),fmt(t.memory_spill_bytes),fmt(t.disk_spill_bytes),fmt(x.duration_ms)];})));
  for(const [name,x] of Object.entries(r.strategies)){const e=x.execution,body=el('div');body.append(el('p','Adaptive plan update observed: '+(e.adaptive_updates_observed?'yes':'no')+'. SQL execution '+e.execution_id+'.','sub'),el('h4','Initial plan'),el('pre',x.initial_plan),el('h4','Final plan'),el('pre',x.final_plan),table(['Stage','Task partitions','Input records','Shuffle read records'],e.stages.flatMap(s=>s.partitions.map(v=>[s.stage_id,v.partition,fmt(v.input_records),fmt(v.shuffle_read_records)]))));detail.append(supplementalDetails(name.replaceAll('_',' ')+' — plans and task partitions',body));}

  const expanded=supplementalDetails('Execution metrics, plans and task partitions',detail);expanded.classList.add('measurement-details');p.append(expanded);
 }else if(kind==='capacity'){
  const g=el('div',undefined,'grid outcomes');
  for(const scale of r.scales){
   const x=r.scenarios.find(v=>v.scale===scale&&v.layer==='iceberg_after');
   if(x)g.append(metric(fmt(scale)+'× modeled scenario',Number(x.modeled_bytes/r.price.billing_unit_bytes).toFixed(3)+' GiB','Iceberg after compaction · USD '+Number(x.s3_equivalent_usd_month).toFixed(4)+' / month S3 equivalent'));
  }
  p.append(el('p','Selected Iceberg after-compaction layout · storage-only equivalent, not a deployed workload or total cost.','sub'),g);
  const detail=el('div');
  detail.append(el('p','S3 Standard equivalent, '+r.price.region+' · USD '+r.price.usd_per_gib_month+' per GiB-month · catalog retrieved '+utcMinute(r.price.retrieved_at),'sub'));
  detail.append(table(['Measured layer','Observed bytes','Observed count','Count unit'],r.observed_baselines.map(x=>[x.layer.replaceAll('_',' '),fmt(x.bytes),fmt(x.files),x.count_kind])));
  for(const scale of r.scales){detail.append(el('h3',scale+'× modeled scenario'),table(['Layer','Modeled GiB','Replicated count','Packing lower bound','USD / month'],r.scenarios.filter(x=>x.scale===scale).map(x=>[x.layer.replaceAll('_',' '),fmt(x.modeled_bytes/r.price.billing_unit_bytes),fmt(x.replicated_layout_count),x.packing_lower_bound===undefined?'—':fmt(x.packing_lower_bound),Number(x.s3_equivalent_usd_month).toFixed(4)])));}
  const details=el('div');for(const x of r.assumptions)details.append(el('p',x,'sub'));const source=el('a','AWS public price catalog');source.href=r.price.source_url;source.target='_blank';source.rel='noopener noreferrer';details.append(source,el('pre',JSON.stringify(r.formulas,null,2)));detail.append(supplementalDetails('Model assumptions and formulas',details));
  detail.append(el('p','Lifecycle strategy: preserve required rollback snapshots, compact small files within partition boundaries, expire eligible snapshots before orphan removal, and choose storage tiers by access pattern.','sub'));
  const expanded=supplementalDetails('Observed baselines, all modeled scenarios and assumptions',detail);expanded.classList.add('measurement-details');p.append(expanded);

 }
 const limitations={orchestration:'Local Airflow with a sequential executor; historical reruns may reuse valid committed generations. Faults are isolated fixtures.',warehouse:'Cold means mark-cache eviction, not cold OS cache. Batch refresh and storage are measured separately; query times are exploratory.',spark:'Historical trades joined to a synthetic hour dimension. Successful tasks of attributed stages only; reused prior stages excluded.',capacity:'Independent, non-additive scenarios; excludes compute, requests, transfer, retrieval, taxes and discounts.'};
 p.append(scopeLimits(limitations[kind]),supplementalReportLink(kind),el('span',' · '),supplementalReportLink(kind,'Run receipt'));
 p.lastChild.href='/data/supplemental/'+kind+'/receipt.json';
 return p;
}
function supplementalRegistry(){
 const p=panel('Supplemental evidence','Additional execution records belong to existing capability groups.');
 p.append(table(['Existing capability','Supplement','State','Report'],supplementalEntries.map(e=>[e.capability_id,supplementalTitles[e.kind],e.status==='passed'?(e.kind==='capacity'?'Modeled · checked':'Reviewed'):'Planned',e.status==='passed'?supplementalReportLink(e.kind):'—'])));
 return p;
}

function render(focus=false){
 if(location.hash==='#content'&&content.querySelector('h1')){content.focus();return;}
 const route=((location.hash==='#content'?'':location.hash.slice(1))||location.pathname.replace(/^\/+|\/+$/g,'')).split('/'),page=legacyRoutes[route[0]]||pages.find(p=>slug(p)===route[0])||pages[0];document.getElementById('crumb').textContent=page;document.title=page+' | NEXUS';document.querySelector('meta[property="og:title"]')?.setAttribute('content',document.title);nav.replaceChildren();pages.forEach(p=>{const link=el('a',p);if(p==='Platform Engineering')link.classList.add('appendix-nav');link.href='#'+slug(p);if(p===page)link.setAttribute('aria-current','page');nav.append(link);});
 const heading=el('h1',page);heading.tabIndex=-1;content.replaceChildren(heading);if(focus){window.scrollTo(0,0);heading.focus({preventScroll:true});}
 if(loadError||!snapshot||!distribution){const p=panel('Evidence unavailable','Snapshot or distribution configuration could not be loaded. No execution status can be verified.');const retry=el('button','Retry','primary');retry.addEventListener('click',load);p.append(retry);content.append(p);return;}
 document.querySelector('.sidefoot').textContent='V'+snapshot.release_index.target_version+' / ENGINEERING LAB';
 if(page==='Overview')overview();else if(page==='Architecture'){architecture();detailed(observabilityEvidence,'Architecture');}else if(page==='Evidence & Docs'){if(route[1])evidenceDetail(route[1]);else{const p=panel('Evidence registry','Search all verified capability groups. Open a capability for its validated report, scope and provenance.');p.append(evidenceRegistry());content.append(p,supplementalRegistry());developer();}}else{const r=routes[page];content.append(panel(...r.intro));if(page==='Data Pipelines')content.append(supplementalCard('orchestration'));if(page==='Data Platform')dataPlatformSummary();if(page==='Performance'){content.append(supplementalCard('warehouse'),supplementalCard('spark'),supplementalCard('capacity'));performanceSummary();}if(page==='Reliability'){failureStories();recoverySummary();}if(page==='Platform Engineering'){const p=panel('Supporting experiments','Appendix: infrastructure and platform tooling. The core cases are in Data Pipelines, Data Platform and Reliability.');const link=el('a','Inspect joint control-plane evidence');link.href='#evidence-docs/control_acceptance';p.append(link);content.append(p);}for(const [fn,key] of r.groups)detailed(fn,key);sectionNavigation(page,route[1]);}
}
window.addEventListener('hashchange',()=>render(true));
function readJSON(path){return fetch(path).then(r=>{if(!r.ok)throw Error(path);return r.json();});}
function load(){
 content.replaceChildren(el('p','Loading verified evidence…','sub'));loadError=false;
 return Promise.all([readJSON('/data/snapshot.json'),readJSON('/data/distribution.json'),readJSON('/data/supplemental/index.json')]).then(async ([s,d,index])=>{
 if(s.schema_version!==1||!Array.isArray(s.runs)||!Array.isArray(s.modules)||!s.metrics||s.release_index?.schema_version!==1||!Array.isArray(s.release_index.capabilities))throw Error('schema');
 if(d.schema_version!==1||typeof d.original_workflow_links!=='boolean'||typeof d.repository!=='string'||!/^https:\/\/github\.com\/[A-Za-z0-9-]+\/[A-Za-z0-9_.-]+$/.test(d.repository)||['.','..'].includes(d.repository.split('/').at(-1)))throw Error('distribution');
 if(index.schema_version!==1||!Array.isArray(index.entries)||index.entries.length!==4||new Set(index.entries.map(e=>e.kind)).size!==4||index.entries.some(e=>!(e.kind in supplementalTitles)||!['planned','passed'].includes(e.status)))throw Error('supplemental index');
 const records=await Promise.all(index.entries.filter(e=>e.status==='passed').map(async e=>{const report=await readJSON('/data/supplemental/'+e.kind+'/report.json');if(report.status!=='passed'||report.kind!==e.kind||report.capability_id!==e.capability_id)throw Error('supplemental report');return [e.kind,report];}));
 supplementalEntries=index.entries;supplementalReports=Object.fromEntries(records);distribution=d;snapshot=s;document.querySelector('header a').href=d.repository;
 }).catch(()=>{loadError=true;}).finally(()=>{try{render();}catch(error){loadError=true;render();}});
}
load();
