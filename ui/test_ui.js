// DOM-independent smoke checks for all localized strings and populated dashboard JS.
// This validates rendering and escaping logic; it is not a browser screenshot test.
const fs=require("fs"),vm=require("vm"),assert=require("assert"),html=fs.readFileSync("dashboard.html","utf8"),script=html.split("<script>")[1].split("</script>")[0];
const all=new Map(),nodes=[];
function el(id){if(!all.has(id))all.set(id,{id,value:"",innerHTML:"",textContent:"",checked:false,className:"",dataset:{},classList:{toggle(){}},addEventListener(){}});return all.get(id)}
for(const m of html.matchAll(/data-i="([^"]+)"/g))nodes.push({dataset:{i:m[1]},textContent:""});
const placeholders=Array.from(html.matchAll(/data-ph="([^"]+)"/g),m=>({dataset:{ph:m[1]},placeholder:""}));
let savedLocale=null;
const context={document:{documentElement:{lang:""},getElementById:el,querySelector:el,querySelectorAll:x=>x==="[data-i]"?nodes:x==="[data-ph]"?placeholders:[]},localStorage:{getItem(){return savedLocale},setItem(key,value){if(key==="gf_lang")savedLocale=value}},setInterval(){},console,Intl,Date,Map,Math,Number,JSON};
vm.createContext(context);vm.runInContext(script,context);
assert.equal(context.document.documentElement.lang,"en-US");
assert.equal(el("lang").value,"en");
assert(el("onboardConnection").textContent.includes("Connection not verified"));
assert(el("onboardNodeStatus").textContent.includes("has not run"));
for(const [saved,expected] of [["zh","zh-CN"],["en","en-US"],["ja","ja-JP"],["es","es-ES"],["invalid","en-US"]]){
  savedLocale=saved;
  const freshNodes=new Map();
  const freshEl=id=>{if(!freshNodes.has(id))freshNodes.set(id,{id,value:"",innerHTML:"",textContent:"",checked:false,className:"",dataset:{},classList:{toggle(){}},addEventListener(){}});return freshNodes.get(id)};
  const fresh={...context,document:{...context.document,getElementById:freshEl,querySelector:freshEl,documentElement:{lang:""}}};
  vm.createContext(fresh);vm.runInContext(script,fresh);
  assert.equal(fresh.document.documentElement.lang,expected);
}
savedLocale=null;
vm.runInContext(`identity={role:"admin"};nodeEnrollData={enabled:true,coordinator_enabled:true};modelData={enabled:true};renderOnboarding();if(!$("onboardNodeStatus").textContent.includes("enabled")||!$("onboardModelStatus").textContent.includes("enabled"))throw Error("enabled status");identity={role:"viewer"};renderOnboarding();if(!$("onboardNodeStatus").textContent.includes("Admin role required"))throw Error("viewer status");clearSession();if(!$("onboardModelStatus").textContent.includes("has not run"))throw Error("stale status")`,context);
const test=vm.runInContext(`
for(const k of [...document.querySelectorAll("[data-i]").map(x=>x.dataset.i),...document.querySelectorAll("[data-ph]").map(x=>x.dataset.ph)])if(!labels[k]||labels[k].length!==4||labels[k].some(x=>!x))throw Error("Missing "+k);
identity={role:"admin",name:"synthetic-fixture",can_operate:true};
data={s:{workers:[{id:"w",node:"n",physical_id:"GPU-demo",backend:"cuda",profile:"llm",state:"ready",drained:false,capacity_bytes:1000000000,telemetry:{model:"<img src=x onerror=alert(1)>",total_mib:1000,free_mib:700,util_pct:20,temperature_c:51},telemetry_age_s:1,software_slice_layout:{slices:[{id:"slice-demo",tenant:"tenant-demo",profile:"model-demo",memory_mib:20}]}}],tenants:[{tenant:"team",quota:{organization:"org",max_pending:10,max_running:2,result_retention_seconds:86400},today:[],unpriced_completed:0,completion_targets:{met:2,terminal:3},llm_usage:{prompt_tokens:20,completion_tokens:4},p95_queue_seconds:null}],queues:[],organizations:[{organization:"org",active:0,running:0,bytes:0,quota:{max_pending:10,max_running:2,max_bytes:999,daily_units:100}}]},llm:[],perf:[],decisions:[],events:[]};
hist=[{ts:1000,slots:1,online:1,available:1,total_mib:1000,free_mib:500,mean_util:20}];
let results=[];for(const l of langs){lang=l;i18n();results.push({lang:document.documentElement.lang,header:document.querySelectorAll("[data-i]").find(x=>x.dataset.i==="console").textContent,table:el("deviceTable").innerHTML,chart:el("utilChart").innerHTML})}results
`.replaceAll('el("','$("'),context);
assert.equal(new Set(test.map(x=>x.header)).size,4);
for(const r of test){assert(r.table.includes("&lt;img"));assert(!r.table.includes("<img"));assert(r.table.includes("slice-demo"));assert(r.table.includes("20 MiB"));assert(r.table.includes("model-demo"));assert(r.chart.includes("<svg>")||r.chart.includes("<svg "))}
vm.runInContext(`clearSession(); if(data!==null||identity!==null||hist.length||busy)throw Error("session not cleared"); if($("deviceTable").innerHTML.includes("GPU-demo"))throw Error("stale private data")`,context);
console.log("PASS: 4 locales, static labels/placeholders, dynamic asset rows, chart, HTML escaping")

// Explicitly authorized diagnostic exports use only the audited POST endpoint.
// Mock the browser download primitives; the actual endpoint has its own HTTP test.
async function testDiagnosticExport(){
  const calls=[],downloads=[],blobs=[];
  const envelope={schema:"tk-support-export-v1",scope:"AGGREGATE_ONLY_NO_CUSTOMER_RECORDS",diagnostic:{hardware_verified:false},triage:[],sha256:"a".repeat(64)};
  let reply=()=>Promise.resolve({ok:true,json:async()=>envelope});
  context.fetch=(path,options)=>{calls.push({path,options});return reply()};
  context.Blob=class {constructor(parts){blobs.push(JSON.parse(parts.join("")))}};
  context.URL={createObjectURL:()=>"blob:diagnostic",revokeObjectURL(){}};
  context.document.createElement=()=>({click(){downloads.push(this.download)}});
  context.setTimeout=()=>{};
  const setRole=role=>vm.runInContext(`lang="en";identity=${role?JSON.stringify({role}):"null"};$("token").value="ephemeral-test";renderExport()`,context);
  const click=()=>el("planExport").onclick();
  for(const role of [null,"viewer","tenant"]){
    setRole(role);assert(el("planExport").disabled);
    await click();assert.equal(calls.length,0);assert.equal(downloads.length,0);
  }
  for(const role of ["admin","operator"]){
    setRole(role);assert(!el("planExport").disabled);
    await click();
    const {path,options}=calls.at(-1);
    assert.equal(path,"/admin/diagnostic-export");assert.equal(options.method,"POST");
    assert.equal(options.body,"{}");assert.equal(options.headers.Authorization,"Bearer ephemeral-test");
    assert.equal(downloads.at(-1),"tensorkeel-support-export.json");
    assert.deepStrictEqual(blobs.at(-1),envelope);
    assert(el("planExportState").textContent.includes("Server-audited"));
  }
  const before=downloads.length;
  reply=()=>Promise.resolve({ok:false,json:async()=>({error:"denied"})});
  await click();assert.equal(downloads.length,before);
  assert(el("planExportState").textContent.includes("Nothing downloaded"));
  reply=()=>Promise.resolve({ok:true,json:async()=>({...envelope,unexpected:"refuse"})});
  await click();assert.equal(downloads.length,before);
  let resolve;
  reply=()=>new Promise(r=>{resolve=r});
  const pending=click(),count=calls.length;
  vm.runInContext("renderPlanning()",context);assert(el("planExport").disabled);
  await click();assert.equal(calls.length,count);
  vm.runInContext('clearSession();$("token").value="new-session-token"',context);
  resolve({ok:true,json:async()=>envelope});await pending;
  assert.equal(downloads.length,before);assert(el("planExport").disabled);
  assert(calls.every(c=>c.path==="/admin/diagnostic-export"&&c.options.method==="POST"));
  // A stored preference never bypasses the role gate; messages exist in all locales.
  vm.runInContext('identity={role:"viewer"};for (const l of langs){lang=l;i18n();if(!$("planExport").disabled||$("planExportState").textContent!==tr("planExportRestricted"))throw Error("localized role gate")}',context);
  console.log("PASS: audited diagnostic POST only, admin/operator, viewer/disconnected denial, invalid envelope, POST denial, duplicate-click and stale-session suppression, 4 localized messages");
}
async function testResourceAccounting(){
  const calls=[];
  const fixture={scope:"PRIVILEGED_RESOURCE_ACCOUNTING_NOT_BILLING",static:{
    utc_submission_day:20000,as_of:1728000000,coverage:{grouped_records:2,ledger_records:7,coverage_complete:false},
    rows:[{tenant:"<img src=x onerror=alert(1)>",profile:"matmul",worker:"w",jobs:2,priced_settled_jobs:1,unpriced_settled_jobs:1,lost_jobs:0,unattributed_lost_attempts:2,estimated_known_cost_yuan:null,sla_met_jobs:0,sla_terminal_jobs:1,sla_overdue_open_jobs:0}],
    gpu:{worker_scan_limit:128,configured_worker_count:129,worker_scan_complete:false,observations:[
      {worker:"w",current_reported_physical_id:"GPU-sim",worker_state:"ready",telemetry_fresh:false,reported_util_pct:88,reported_total_mib:99,reported_free_mib:77,configured_worker_rate_yuan_per_hour:12},
      {worker:"fresh",current_reported_physical_id:"GPU-current",worker_state:"ready",telemetry_fresh:true,reported_util_pct:15,reported_total_mib:20,reported_free_mib:10,configured_worker_rate_yuan_per_hour:null}
    ]}},serving:{enabled:true,utc_submission_day:20000,as_of:1728000001,coverage:{grouped_records:1,ledger_records:1,coverage_complete:true},rows:[{tenant:"team",model:"reviewed-model",replica:"replica-test",requests:1,uncertain_requests:1,quota_charged_tokens:75,successful_input_tokens:0,successful_output_tokens:0,measured_token_requests:0,successful_mean_wall_seconds:null,wall_samples:0}]}};
  let reply=()=>Promise.resolve({ok:true,json:async()=>fixture});
  context.fetch=(path,options)=>{calls.push({path,options});return reply()};
  const setRole=role=>vm.runInContext(`lang="en";identity=${role?JSON.stringify({role}):"null"};$("token").value="ephemeral-accounting";renderAccounting()`,context);
  const click=()=>el("accountingRefresh").onclick();
  for(const role of [null,"viewer","tenant","worker","metrics"]){
    setRole(role);assert(el("accountingRefresh").disabled);await click();assert.equal(calls.length,0);
    assert(el("accountingDetails").hidden);
  }
  for(const role of ["admin","operator"]){
    setRole(role);assert(!el("accountingRefresh").disabled);
    await click();
    assert.equal(calls.at(-1).path,"/admin/resource-accounting");
    assert(!calls.at(-1).options.method||calls.at(-1).options.method==="GET");
    assert.equal(calls.at(-1).options.headers.Authorization,"Bearer ephemeral-accounting");
    assert(!el("accountingDetails").hidden);
    assert(el("accountingStaticCoverage").textContent.includes("2 / 7"));
    assert(el("accountingStaticCoverage").textContent.includes("Incomplete group coverage"));
    const ledger=el("accountingStaticTable").innerHTML;
    assert(ledger.includes("&lt;img"));assert(!ledger.includes("<img"));assert(ledger.includes("0 / 2"));assert(ledger.includes("—"));
    const gpu=el("accountingGpuTable").innerHTML;assert(!gpu.includes(">88"));assert(!gpu.includes("77 / 99"));assert(gpu.includes("10 / 20"));assert(gpu.includes("15.0"));
    assert(el("accountingGpuCoverage").textContent.includes("Scan incomplete"));
    assert(el("accountingServingTable").innerHTML.includes("replica-test"));assert(el("accountingServingTable").innerHTML.includes(">75<"));
  }
  setRole("viewer");assert(el("accountingDetails").hidden);assert(!el("accountingStaticTable").innerHTML.includes("&lt;img"));
  vm.runInContext('for(const l of langs){lang=l;i18n();if(!$("accountingRefresh").disabled||$("accountingState").textContent!==tr("accountingDenied"))throw Error("localized accounting role gate")}',context);
  setRole("admin");
  reply=()=>Promise.resolve({ok:false,status:403});
  await click();assert(el("accountingDetails").hidden);assert(el("accountingState").textContent.includes("unavailable"));
  let resolve;reply=()=>new Promise(r=>{resolve=r});
  const pending=click(),n=calls.length;await click();assert.equal(calls.length,n);
  vm.runInContext('clearSession();$("token").value="new-accounting-token"',context);
  resolve({ok:true,json:async()=>fixture});await pending;
  assert(el("accountingDetails").hidden);assert(!el("accountingStaticTable").innerHTML.includes("&lt;img"));
  assert(calls.every(c=>c.path==="/admin/resource-accounting"));
  console.log("PASS: privileged resource accounting GET, five role denials, incomplete coverage, null cost, stale GPU telemetry, separate serving tokens, escaping, failure and session-race suppression, 4 locale role gate");
}
testDiagnosticExport().then(testResourceAccounting).catch(e=>{console.error(e);process.exitCode=1});
