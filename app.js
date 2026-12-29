'use strict';
const stages=[
 {name:'Ingest',tag:'SOURCE INGESTION',headline:'Capture the incoming data.',short:'Organize upstream files and validate arrival, naming, size, and completeness before downstream processing.',title:'Source ingestion',detail:'Verify upstream file arrival, validate naming and completeness, and prepare data for HDFS ingestion with controlled job scheduling.',code:'hdfs dfs -ls -h /data/landing/\n# Validate files before ingestion',log:'Source availability checked; 5 synthetic files accepted.',color:'#4be4dc'},
 {name:'Store',tag:'DISTRIBUTED STORAGE',headline:'Store data for scale.',short:'Land structured and raw inputs in distributed storage, organized for efficient access and reliable downstream use.',title:'Distributed storage',detail:'Use Hadoop HDFS and structured Hive or HBase tables to organize incoming data and make it available to parallel downstream processing.',code:"CREATE TABLE IF NOT EXISTS staging_orders (\n  order_id BIGINT, updated_at TIMESTAMP\n) STORED AS PARQUET;",log:'Example landing data written and partition registered.',color:'#69aaff'},
 {name:'Process',tag:'DISTRIBUTED COMPUTE',headline:'Transform data intelligently.',short:'Apply Spark and PySpark transformations, tune distributed execution, and deliver a consistent analytical dataset.',title:'Distributed processing',detail:'Apply Spark SQL and PySpark transformations. Filter early, inspect execution plans, and choose appropriate partitioning or join strategies.',code:'from pyspark.sql import functions as F\nclean = raw.filter(F.col("order_id").isNotNull())\nclean.explain("formatted")',log:'Sample PySpark transformation completed.',color:'#b3a0ff'},
 {name:'Validate',tag:'DATA QUALITY',headline:'Quality is a release gate.',short:'Check freshness, counts, key constraints and consistency before marking a pipeline output ready.',title:'Data quality & reliability',detail:'Detect missing files, null keys, unexpected record counts and duplicates. Treat data quality as a release gate rather than assuming a green job guarantees reliable data.',code:'from pyspark.sql import functions as F\nassert clean.filter(F.col("order_id").isNull()).count() == 0\n# Apply reconciliation checks',log:'Synthetic count, null-key and reconciliation checks passed.',color:'#74efae'},
 {name:'Deliver',tag:'DATA DELIVERY',headline:'Deliver output that teams trust.',short:'Publish validated data and downstream extracts, then verify dependent jobs and data freshness.',title:'Downstream delivery',detail:'Provide curated outputs and data extracts to business consumers. Check delivery freshness, record counts and scheduler dependencies against agreed expectations.',code:'SELECT business_date, COUNT(*) AS rows\nFROM curated_orders\nGROUP BY business_date;',log:'Sample batch published; downstream readiness confirmed.',color:'#80d8ff'}
];
const $=s=>document.querySelector(s), $$=s=>Array.from(document.querySelectorAll(s));
let active=0, runTimer=null, runToken=0, batchRunning=false;
function selectStage(i){i=Number(i);if(!stages[i])return;active=i;const s=stages[i];
 $$('.stage-button,.pipeline-step').forEach(b=>{const yes=Number(b.dataset.stage)===i;b.classList.toggle('active',yes&&b.classList.contains('stage-button'));b.classList.toggle('selected',yes&&b.classList.contains('pipeline-step'));b.setAttribute('aria-pressed',String(yes));});
 $('.visual-index').textContent=String(i+1).padStart(2,'0')+' / 05';$('#stageTag').textContent=s.tag;$('#stageTitle').textContent=s.headline;$('#stageDescription').textContent=s.short;$('#detailLabel').textContent=String(i+1).padStart(2,'0')+' / '+s.tag;$('#detailTitle').textContent=s.title;$('#detailText').textContent=s.detail;$('#detailCode').textContent=s.code;
}
$$('[data-stage]').forEach(b=>b.addEventListener('click',()=>selectStage(b.dataset.stage)));
function addLog(label,text){const p=document.createElement('p');const sp=document.createElement('span');sp.textContent='['+label+'] ';p.append(sp,document.createTextNode(text));$('#log').append(p);}
function resetBatch(){++runToken;clearTimeout(runTimer);batchRunning=false;$$('.pipeline-step').forEach(b=>b.classList.remove('current','completed'));$('#log').replaceChildren();addLog('READY','Awaiting sample batch.');$('#runStatus').className='status-pill';$('#runStatus').textContent='Ready';$('#progressBar').style.width='0%';$('#progressLabel').textContent='No sample batch running';$('#runBatch').disabled=false;selectStage(0);}
function runBatch(){resetBatch();batchRunning=true;const token=runToken;$('#runStatus').textContent='Running';$('#runStatus').classList.add('running');$('#runBatch').disabled=true;$('#log').replaceChildren();addLog('START','Synthetic execution started.');
 const steps=$$('.pipeline-step');let i=0;
 function next(){if(token!==runToken)return;if(i===5){batchRunning=false;$('#runStatus').className='status-pill done';$('#runStatus').textContent='Complete';$('#runBatch').disabled=false;$('#progressLabel').textContent='5 of 5 stages complete';addLog('DONE','Illustrative batch completed successfully.');return;}
 selectStage(i);steps[i].classList.add('current');$('#progressLabel').textContent='Executing '+stages[i].name+' ('+(i+1)+'/5)';const index=i;runTimer=setTimeout(()=>{if(token!==runToken)return;steps[index].classList.remove('current');steps[index].classList.add('completed');$('#progressBar').style.width=((index+1)*20)+'%';addLog('PASS',stages[index].log);i++;next();},650);}
 next();
}
$('#runBatch').addEventListener('click',runBatch);$('#resetBatch').addEventListener('click',resetBatch);
const skills=[
 ['Apache Spark','SP','processing','Distributed compute'],['PySpark','PS','processing','Data transformations'],['Spark SQL','SQ','processing','Query optimization'],['ETL / Data pipelines','ET','processing','Batch processing'],
 ['Hadoop','HD','storage','Big data ecosystem'],['HDFS','HF','storage','Distributed storage'],['Apache Hive','HV','storage','Data warehousing'],['HBase','HB','storage','NoSQL storage'],
 ['Python','PY','programming','Engineering & automation'],['SQL','SQL','programming','Queries & transformations'],['Shell Scripting','SH','programming','Linux automation'],['Scala (Basics)','SC','programming','Foundational familiarity'],
 ['Data Quality','DQ','reliability','Validation & reconciliation'],['Production Support','PR','reliability','Incident resolution'],['ServiceNow','SN','reliability','Service operations'],['Workload Automation','WA','reliability','Job scheduling'],
 ['Git / Bitbucket','GT','tooling','Version control'],['Jenkins','CI','tooling','CI/CD workflows'],['Linux','LX','tooling','Command-line operations'],['DBVisualizer','DB','tooling','Database analysis'],['Sqoop (Basics)','SQ','tooling','Foundational familiarity'],['Rational ClearQuest','CQ','tooling','Issue tracking']
];
const skillGrid=$('#skillGrid');skills.forEach(([name,icon,category,desc])=>{const card=document.createElement('article');card.className='skill-card';card.dataset.cat=category;const ic=document.createElement('span');ic.className='skill-icon';ic.setAttribute('aria-hidden','true');ic.textContent=icon;const d=document.createElement('div');const h=document.createElement('h3');h.textContent=name;const p=document.createElement('p');p.textContent=desc;d.append(h,p);card.append(ic,d);skillGrid.append(card);});
$$('[data-filter]').forEach(b=>b.addEventListener('click',()=>{const f=b.dataset.filter;$$('[data-filter]').forEach(x=>{const y=x===b;x.classList.toggle('active',y);x.setAttribute('aria-pressed',String(y));});$$('.skill-card').forEach(c=>c.classList.toggle('hide',f!=='all'&&c.dataset.cat!==f));}));
const menu=$('.menu'),nav=$('.nav nav');menu.addEventListener('click',()=>{const open=nav.classList.toggle('open');menu.setAttribute('aria-expanded',String(open));});
$$('.nav nav a').forEach(a=>a.addEventListener('click',()=>{nav.classList.remove('open');menu.setAttribute('aria-expanded','false');}));
if('IntersectionObserver' in window){const navObserver=new IntersectionObserver(entries=>{for(const e of entries)if(e.isIntersecting)$$('.nav nav a').forEach(a=>a.classList.toggle('active',a.getAttribute('href')==='#'+e.target.id));},{rootMargin:'-25% 0px -60% 0px'});$$('main section[id]').forEach(el=>navObserver.observe(el));}
selectStage(0);

// True 3D scene: world coordinates projected through a perspective camera.
// Every solid face, ground line and particle is transformed by the same camera.
const canvas=$('#pipelineCanvas'),ctx=canvas.getContext('2d'),motion=window.matchMedia('(prefers-reduced-motion: reduce)');
const positions=[[-3.9,0,.65],[-1.95,0,-.65],[0,0,.65],[1.95,0,-.65],[3.9,0,.65]];
let w=1,h=1,dpr=1,yaw=-.32,pitch=.49,drag=false,moved=false,px=0,py=0,centers=[],lastTime=0,frame=0;
const clamp=(v,a,b)=>Math.max(a,Math.min(b,v));
function resize(){let r=canvas.getBoundingClientRect();w=r.width||600;h=r.height||300;dpr=Math.min(window.devicePixelRatio||1,2);canvas.width=Math.round(w*dpr);canvas.height=Math.round(h*dpr);ctx.setTransform(dpr,0,0,dpr,0,0);if(motion.matches)paint(0);}
function project(p){let [x,y,z]=p;const cy=Math.cos(yaw),sy=Math.sin(yaw),cx=Math.cos(pitch),sx=Math.sin(pitch);let rx=x*cy+z*sy,rz=-x*sy+z*cy;let ry=y*cx-rz*sx,depth=y*sx+rz*cx;const camera=14;let scale=Math.min(w/10.5,h/6.6)*camera/(camera+depth);return {x:w/2+rx*scale,y:h*.48-ry*scale,z:depth,scale};}
function col(hex,alpha){return hex+Math.round(clamp(alpha,0,1)*255).toString(16).padStart(2,'0');}
function line(a,b,color,thick=1){ctx.beginPath();ctx.moveTo(a.x,a.y);ctx.lineTo(b.x,b.y);ctx.strokeStyle=color;ctx.lineWidth=thick;ctx.stroke();}
function polygon(points,fill,stroke,thick=1){ctx.beginPath();ctx.moveTo(points[0].x,points[0].y);for(let k=1;k<points.length;k++)ctx.lineTo(points[k].x,points[k].y);ctx.closePath();ctx.fillStyle=fill;ctx.fill();if(stroke){ctx.strokeStyle=stroke;ctx.lineWidth=thick;ctx.stroke();}}
function cube(pos,size,color,selected){const [x,y,z]=pos;const s=size/2;const points=[[-s,-s,-s],[s,-s,-s],[s,s,-s],[-s,s,-s],[-s,-s,s],[s,-s,s],[s,s,s],[-s,s,s]].map(v=>project([x+v[0],y+v[1],z+v[2]]));const faces=[[0,1,2,3],[4,5,6,7],[0,4,7,3],[1,5,6,2],[3,2,6,7],[0,1,5,4]].map((ids,i)=>({p:ids.map(k=>points[k]),z:ids.reduce((a,k)=>a+points[k].z,0)/4,i})).sort((a,b)=>b.z-a.z);ctx.save();ctx.shadowBlur=selected?18:6;ctx.shadowColor=color;for(const f of faces){const alpha=[.08,.13,.16,.23,.28,.04][f.i]+(selected?.18:0);polygon(f.p,col(color,alpha),col(color,selected?.95:.55),selected?1.4:.8);}ctx.restore();}
function paint(now){ctx.clearRect(0,0,w,h);let t=motion.matches?0:now/1000;const bg=ctx.createRadialGradient(w*.5,h*.45,5,w*.5,h*.45,Math.max(w,h)*.58);bg.addColorStop(0,'#173148');bg.addColorStop(.55,'#0c192c');bg.addColorStop(1,'#070d17');ctx.fillStyle=bg;ctx.fillRect(0,0,w,h);
 // ground plane, orthographic-feeling coordinate grid in actual 3D perspective
 for(let x=-6;x<=6;x++)line(project([x,-.9,-3.3]),project([x,-.9,3.3]),'rgba(106,170,205,.13)');
 for(let z=-3;z<=3;z++)line(project([-6,-.9,z]),project([6,-.9,z]),'rgba(106,170,205,.13)');
 line(project([-6,-.9,0]),project([6,-.9,0]),'rgba(92,235,215,.23)',1.2);
 // hovering data channels and packet motion
 for(let i=0;i<4;i++){const a=positions[i],b=positions[i+1];const p1=project([a[0],.1,a[2]]),p2=project([b[0],.1,b[2]]);ctx.save();ctx.shadowBlur=11;ctx.shadowColor=stages[i].color;line(p1,p2,col(stages[i].color,.65),2);ctx.restore();
  for(let k=0;k<3;k++){let u=(t*.40+k/3+i*.21)%1;let p=project([a[0]+(b[0]-a[0])*u,.1+Math.sin(u*Math.PI)*.10,a[2]+(b[2]-a[2])*u]);ctx.beginPath();ctx.arc(p.x,p.y,batchRunning?3.6:2.1,0,Math.PI*2);ctx.fillStyle=stages[i].color;ctx.shadowColor=stages[i].color;ctx.shadowBlur=10;ctx.fill();ctx.shadowBlur=0;}}
 // glow floors, geometry with 3D depth sorting
 let order=positions.map((p,i)=>({p,i,depth:project(p).z})).sort((a,b)=>b.depth-a.depth);
 centers=positions.map((p,i)=>({...project([p[0],.15,p[2]]),i}));
 for(let {p,i} of order){const selected=i===active,c=stages[i].color;let plane=[[-.85,-.85], [.85,-.85],[.85,.85],[-.85,.85]].map(v=>project([p[0]+v[0],-.86,p[2]+v[1]]));polygon(plane,col(c,selected?.14:.045),col(c,selected?.7:.3));
  // two stacked translucent data volumes
  const bob=motion.matches?0:Math.sin(t*1.5+i*.9)*.055;
  cube([p[0],-.36+bob,p[2]],1.20,c,selected);cube([p[0],.43+bob,p[2]],.94,c,selected);
  if(selected){const halo=Array.from({length:49},(_,k)=>{const a=k/48*Math.PI*2;return project([p[0]+Math.cos(a)*.94,-.82,p[2]+Math.sin(a)*.94]);});ctx.beginPath();halo.forEach((v,k)=>k?ctx.lineTo(v.x,v.y):ctx.moveTo(v.x,v.y));ctx.strokeStyle=col(c,.8);ctx.lineWidth=1.2;ctx.stroke();}
 }
 // readable labels independent of 3D rotation
 for(let i=0;i<5;i++){let p=positions[i],v=project([p[0],-1.25,p[2]]),selected=i===active;ctx.font='700 '+(w<430?10:12)+'px ui-monospace, monospace';ctx.textAlign='center';ctx.fillStyle=selected?stages[i].color:'#a0b6cb';ctx.fillText(stages[i].name.toUpperCase(),v.x,v.y+12);if(selected){ctx.font='10px ui-monospace, monospace';ctx.fillStyle='#50eed5';ctx.fillText('0'+(i+1),v.x,v.y+27);}}
 ctx.textAlign='left';
}
function animate(now){lastTime=now;if(!motion.matches){if(!drag&&Math.abs(yaw+.32)<.10)yaw=-.32+Math.sin(now/7000)*.035;paint(now);frame=requestAnimationFrame(animate);}else paint(0);}
function start(){cancelAnimationFrame(frame);frame=requestAnimationFrame(animate);}
canvas.addEventListener('pointerdown',e=>{drag=true;moved=false;px=e.clientX;py=e.clientY;canvas.setPointerCapture(e.pointerId);});
canvas.addEventListener('pointermove',e=>{if(!drag)return;const dx=e.clientX-px,dy=e.clientY-py;if(Math.abs(dx)+Math.abs(dy)>2)moved=true;yaw=clamp(yaw+dx*.008,-1.1,1.1);pitch=clamp(pitch+dy*.007,.18,.95);px=e.clientX;py=e.clientY;paint(lastTime);});
canvas.addEventListener('pointerup',e=>{if(!drag)return;drag=false;if(!moved){const r=canvas.getBoundingClientRect();let best=null,min=Infinity;centers.forEach(c=>{let d=Math.hypot(e.clientX-r.left-c.x,e.clientY-r.top-c.y);if(d<min){min=d;best=c;}});if(best&&min<60)selectStage(best.i);}if(motion.matches)paint(0);});
canvas.addEventListener('pointercancel',()=>drag=false);
$('#resetView').addEventListener('click',()=>{yaw=-.32;pitch=.49;paint(0);});
$$('[data-stage]').forEach(b=>b.addEventListener('click',()=>{if(motion.matches)paint(0);}));
if(ctx){const observer=new ResizeObserver(resize);observer.observe(canvas);resize();start();motion.addEventListener('change',start);}
