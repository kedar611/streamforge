'use strict';
const $=s=>document.querySelector(s), fmt=n=>Number(n||0).toLocaleString(), esc=s=>String(s??'—').replace(/[&<>"']/g,c=>'&#'+c.charCodeAt(0)+';');
const badge=s=>'<em class="'+esc(s)+'">'+esc(s)+'</em>', clock=s=>new Date(s).toLocaleTimeString();
const tabs=['Pipeline','Metrics','Checkpoints','Recoveries','Results','Specification'];
let job='',tab=tabs[0],kind='main',seq=0,busy=false,pending=false;
async function api(path,body){
 const r=await fetch('/api/v1/'+path,{cache:'no-store',signal:AbortSignal.timeout(9000),...(body===undefined?{}:{method:'POST',headers:{'Content-Type':'application/x-yaml'},body})});
 const data=await r.json();if(!r.ok)throw Error(data.error||r.statusText);return data;
}
function table(cols,rows){
 if(!rows?.length)return '<p>No records yet.</p>';
 return '<div class="scroll"><table><thead><tr>'+cols.map(x=>'<th>'+esc(x)+'</th>').join('')+'</tr></thead><tbody>'+rows.map(row=>'<tr>'+row.map(x=>'<td>'+esc(x)+'</td>').join('')+'</tr>').join('')+'</tbody></table></div>';
}
function draw(samples){
 const c=$('canvas');if(!c)return;const ctx=c.getContext('2d');c.width=c.clientWidth*2;c.height=304;ctx.scale(2,2);
 const w=c.width/2,max=Math.max(1,...samples.map(s=>s.rate));
 ctx.font='12px system-ui';ctx.fillStyle='#586c7d';
 for(let i=0;i<=2;i++){let y=15+i*55;ctx.fillText(fmt(Math.round(max*(1-i/2))),1,y+3);ctx.fillRect(65,y,w-70,.35)}
 ctx.strokeStyle='#008574';ctx.lineWidth=2;ctx.beginPath();
 samples.forEach((s,i)=>{const x=65+(w-72)*i/Math.max(samples.length-1,1),y=125-110*Math.max(0,s.rate)/max;ctx.lineTo(x,y);ctx.fillRect(x-1,y-1,3,3)});ctx.stroke();
 ctx.fillText(clock(samples[0].ts),65,147);if(w>290)ctx.fillText(clock(samples.at(-1).ts),w-90,147)
}
function view(j,d){
 const m=j.event_time||{},v=$('#view');let out='',a=[];
 if(tab==='Pipeline'){
 out='<div class="flow">'+(d.nodes||[]).map(n=>'<div class="node"><small>'+esc(n.type)+' · ×'+esc(n.parallelism)+'</small><br><b>'+esc(n.id)+'</b><br><small>'+esc(n.inputs?.length?'← '+n.inputs.join(' + '):'Input')+'</small></div>').join('')+'</div>';
 out+=table(['Task','Worker','Status','Processed','Error'],(j.tasks||[]).map(t=>[t.task_id,t.worker_id,t.status,t.metrics?.events_processed,t.error]));
 }else if(tab==='Metrics'){
 a=(d.samples||[]).sort((x,y)=>x.id-y.id);const last=a.at(-1);
 out='<b>Operator events / second</b>'+(last?'<canvas aria-label="Throughput over recent samples"></canvas><p>Latest sample '+clock(last.ts)+' · '+fmt(last.queue_records)+' queued · '+fmt(last.state_bytes)+' state bytes</p>':'<p>No samples yet. Short jobs may finish before the first sample.</p>');
 out+='<p>Late accepted '+fmt(m.late_accepted)+' · Late rejected '+fmt(m.late_rejected)+' · Invalid '+fmt(m.rejected)+'</p>';
 out+=table(['Source task','Worker','Read','Watermark'],(m.source_watermarks||[]).map(s=>[s.task_id,s.worker_id,s.events_read,s.watermark>8.64e15?'End':s.watermark< -8.64e15?'Waiting':new Date(s.watermark).toISOString()]));
 }else if(tab==='Checkpoints')out=table(['ID','Attempt','Status','Trigger','Time (ms)','Alignment (ms)','Rows','Error'],d.checkpoints.map(c=>[c.checkpoint_id,c.attempt,c.status,c.trigger,c.duration_ms,c.align_ms,c.records_committed,c.error]));
 else if(tab==='Recoveries')out=table(['From','To','Restored checkpoint','Time (ms)','Reason'],d.recoveries.map(r=>[r.failed_attempt,r.new_attempt,r.restore_checkpoint,r.completed_at?r.duration_ms:'Pending',r.reason]));
 else if(tab==='Results')out='<div class="row">'+['main','late','reject'].map(k=>'<button data-kind="'+k+'" class="'+(kind===k?'primary':'')+'">'+k+'</button>').join('')+'<small>Showing up to 50 committed records</small></div><br>'+table(['Key','Payload','Record ID'],(d.records||[]).map(r=>[r.key,JSON.stringify(r.payload),r.id]));
 else out='<pre>'+esc(j.spec_yaml)+'</pre>';
 const pos=v.querySelector('.scroll')?.scrollLeft||0;
 if(v.dataset.html!==out){v.innerHTML=out;v.dataset.html=out;if(v.querySelector('.scroll'))v.querySelector('.scroll').scrollLeft=pos}
 if(a.length)draw(a)
}
async function refresh(){
 const ticket=++seq;busy=true;
 try{
 const [o,w,l]=await Promise.all(['overview','workers','jobs'].map(p=>api(p)));if(ticket!==seq)return;
 $('#stats').innerHTML=[['Active workers',o.workers_active+' / '+o.workers_total],['Total jobs',o.jobs_total],['Committed rows',fmt(o.committed_records)],['Retries',o.recoveries_recorded]].map(([k,v])=>'<div class="card"><span class="muted">'+k+'</span><strong>'+v+'</strong></div>').join('');
 $('#workers').innerHTML=w.workers.map(x=>'<div class="card"><div class="row"><b>'+esc(x.id)+'</b>'+badge(x.status)+'</div><progress max="'+Number(x.slots)+'" value="'+Number(x.slots_used)+'"></progress><small>'+fmt(x.slots_used)+' / '+fmt(x.slots)+' slots · '+esc(x.address)+'</small></div>').join('')||'<p>Waiting for workers to register.</p>';
 if(!l.jobs.some(x=>x.id===job))job=l.jobs.at(-1)?.id||'';
 const opts=l.jobs.map(x=>'<option>'+esc(x.id)+'</option>').join('');if($('#choice').innerHTML!==opts)$('#choice').innerHTML=opts;$('#choice').value=job;
 $('article').hidden=!job;$('#checkpoint').disabled=$('#cancel').disabled=true;
 if(job){
 const path='jobs/'+encodeURIComponent(job),suffix=['graph','metrics','checkpoints','recoveries','results?limit=50&kind='+kind][tabs.indexOf(tab)];
 const [j,d]=await Promise.all([api(path),suffix?api(path+'/'+suffix):null]);if(ticket!==seq)return;
 $('#checkpoint').disabled=pending||j.state!=='RUNNING';$('#cancel').disabled=pending||['FINISHED','CANCELLED','FAILED'].includes(j.state);
 $('#headline').innerHTML='<strong>'+esc(j.id)+'</strong>'+badge(j.state)+'<p>Attempt '+fmt(j.attempt)+' · '+fmt(j.tasks_done)+' / '+fmt(j.tasks_total)+' tasks complete · Checkpoint '+fmt(j.last_committed_checkpoint)+' · '+fmt(j.committed_records)+' committed rows</p>'+(j.error?'<div class="alert">'+esc(j.error)+'</div>':'');
 view(j,d);
 }else $('#headline').textContent='';
 $('#sync').textContent='● Updated '+new Date().toLocaleTimeString();$('#error').textContent='';
 }catch(e){if(ticket===seq){$('#sync').textContent='Offline / stale';$('#error').textContent=e.message;$('#checkpoint').disabled=$('#cancel').disabled=true}}
 finally{if(ticket===seq)busy=false}
}
function selectTab(t){tab=t;$('#tabs').innerHTML=tabs.map(x=>'<button class="'+(x===t?'on':'')+'">'+x+'</button>').join('');$('#view').textContent='Loading…';delete $('#view').dataset.html;refresh()}
$('#tabs').onclick=e=>{if(e.target.matches('button'))selectTab(e.target.textContent)};
$('#choice').onchange=e=>{job=e.target.value;selectTab(tab)};
$('#view').onclick=e=>{if(e.target.dataset.kind){kind=e.target.dataset.kind;refresh()}};
$('#create').onclick=()=>{$('#problem').textContent='';$('dialog').showModal()};
$('#close').onclick=()=>$('dialog').close();
$('#file').onchange=async e=>{if(e.target.files[0])$('#spec').value=await e.target.files[0].text()};
$('#form').onsubmit=async e=>{e.preventDefault();const b=e.submitter;b.disabled=true;try{const j=await api('jobs',$('#spec').value);job=j.id;$('dialog').close();selectTab('Pipeline')}catch(err){$('#problem').textContent=err.message}finally{b.disabled=false}};
for(const action of ['cancel','checkpoint'])$('#'+action).onclick=async()=>{
 if(pending||!job||(action==='cancel'&&!confirm('Cancel '+job+'?')))return;
 pending=true;try{await api('jobs/'+encodeURIComponent(job)+'/'+action,'');if(action==='checkpoint')selectTab('Checkpoints')}catch(e){alert(e.message)}finally{pending=false;refresh()}
};
selectTab(tab);setInterval(()=>{if(!busy&&!document.hidden)refresh()},2000);
