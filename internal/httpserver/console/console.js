"use strict";

const $ = id => document.getElementById(id);
const sections = {overview:"集群概览", nodes:"节点", targets:"Target", chains:"复制链", tables:"链表", risks:"链风险", recoveries:"恢复任务", trends:"趋势与作业", simulate:"影响模拟", plans:"维护计划"};
const riskNames = {
  HeadOrTailRoleRisk:"链头或链尾不可服务", PhysicalDeviceSharedOrUnknown:"设备共享或未知",
  ServingReplicaReduced:"服务副本不足", FailureDomainShared:"故障域不满足策略",
  PreferredFailureDomainShared:"未满足优选故障域", RecoveryInProgress:"正在恢复", StateUnknown:"状态未知"
};
const statuses = {Serving:"服务中", Syncing:"同步中", Offline:"离线", Unknown:"未知"};
const actions = {EvaluateMaintenance:"节点维护",EvaluateMaintenanceBatch:"批次维护",FailNode:"节点故障",FailSSD:"SSD 故障",FailRack:"机架故障",FailNetworkDomain:"网络域故障"};
const messages = {
  catalogue_unavailable:"保留目录不可用或超过查询上限，请按摘要查询。",
  approval_or_observation_changed:"计划、审批或观测已变化，请重新查询。",
  unauthorized:"请检查访问凭据。", forbidden:"访问凭据无效，请重新输入。",
  busy:"查询繁忙，稍后重试。",cluster_unavailable:"找不到唯一集群，请核对集群 ID。",
  snapshot_unavailable:"快照不可用或校验失败。请检查集群 ID 和最近一次采集。",
  invalid_query:"查询参数无效，请检查 ID 和筛选条件。",invalid_policy:"当前策略无效，请检查策略配置。",
  query_timeout:"查询超时，请稍后重试。",baseline_unavailable:"快照不满足模拟条件，请刷新快照。",
  baseline_changed:"模拟期间快照或策略发生变化，请刷新后重试。",
  policy_changed:"当前策略已变化，请刷新快照。",analysis_unavailable:"分析无法完成，请核对资源 ID、恢复预算和采集质量。",
  workload_budget_exceeded:"作业与链的关联数超过预算，请缩小采集范围。",
  query_too_large:"快照超过在线查询上限，请使用离线分析。",
  response_too_large:"结果超过响应大小限制，请缩小查询范围。"
};
const content = $("content");
const number = value => value == null ? "未知" : value.toLocaleString("zh-CN",{maximumFractionDigits:2});
const pct = (part,total) => total ? number(100*part/total)+"%" : "未知";
const timestamp = time => new Date(time).toLocaleString("zh-CN",{hour12:false});
let token = "", cluster = "", meta, request, receivedAt, overview, timer;

function el(tag, cls, ...children) {
  const node = document.createElement(tag);
  if (cls) node.className = cls;
  for (const child of children) if (child != null) node.append(child);
  return node;
}
function svg(tag,attrs) {
  const node = document.createElementNS("http://www.w3.org/2000/svg",tag);
  for (const [name,value] of Object.entries(attrs)) node.setAttribute(name,value);
  return node;
}
function icon(name) {
  const node = svg("svg",{class:"icon","aria-hidden":true});
  node.append(svg("use",{href:"#"+name}));
  return node;
}
function button(label,onClick,cls="link") {
  const node = el("button",cls,label);
  node.type="button";
  node.onclick=onClick;
  return node;
}
function badge(text,kind="") {return el("span","tag "+kind,text);}
function state(value) {
  const kind = ["Healthy","Serving","Pass","HEARTBEAT_CONNECTED","Approved"].includes(value) ? "good" :
    ["Blocked","Offline","Failed","Degraded"].includes(value) ? "bad" : "caution";
  return badge(value || "未知",kind);
}
function facts(entries) {
  return el("div","facts",...Object.entries(entries).map(([key,value])=>
    el("div","",el("small","",key),el("code","",value ?? "未知"))));
}
function jump(text,to,query={}) {return button(text,()=>show(to,query));}
function navigation() {
  const nav=document.querySelector("nav");
  const labels={overview:"总览",nodes:"拓扑",risks:"诊断",simulate:"维护"};
  for (const [key,title] of Object.entries(sections)) {
    if (labels[key]) nav.append(el("small","",labels[key]));
    const item=button(title,()=>show(key),"");
    item.prepend(icon(key==="trends"?"risks":key));
    item.dataset.page=key;
    nav.append(item);
  }
}

function disconnect() {
  request?.abort();
  clearInterval(timer);
  request=meta=overview=null;
  token=cluster=$("token").value="";
  $("workspace").hidden=true;
  $("login").hidden=false;
  $("identity").open=false;
  for (const id of ["content","cluster-name","metadata","warning","error","subtitle","role","login-error"]) $(id).replaceChildren();
  $("connect").disabled=false;
  $("token").focus();
}
function expired() {
  return meta.stale || Date.parse(meta.serverTime)+(Date.now()-receivedAt)>=Date.parse(meta.validUntil);
}
function updateAge() {
  if (!meta) return;
  const stale=expired();
  const label=stale?"快照已过期":!meta.current?"历史快照":!meta.lastCaptureComplete||!meta.complete?"采集不完整":!meta.canSimulate?"仅供查看":"快照有效";
  $("subtitle").replaceChildren(badge(label,stale||!meta.canSimulate?"caution":"good"),"  "+timestamp(meta.observedAt)+" · 配置 v"+meta.configVersion);
  $("warning").textContent=(stale||!meta.canSimulate) ?
    "当前快照仅供查看。请确认最近一次采集完整、版本一致且未过期，再刷新快照进行模拟。" : "";
  const verdict=$("rejoin-result");
  if (verdict && Date.parse(meta.serverTime)+(Date.now()-receivedAt)>=Number(verdict.dataset.until)) {
    verdict.textContent="复核已过期，请重新检查";
    verdict.className="tag caution";
  }
  for (const b of content.querySelectorAll("#run,.needs-fresh")) b.disabled=stale||!meta.canSimulate;
  if (stale||!meta.canSimulate) content.querySelectorAll(".draft").forEach(e=>e.replaceChildren());
}
function bind(response,info) {
  meta=info;
  receivedAt=Date.now();
  $("cluster-name").textContent=meta.clusterId;
  $("role").textContent=response.headers.get("X-3fsrf-Leader")==="true"?"Leader":"Replica";
  $("metadata").replaceChildren(facts({"快照 SHA-256":meta.snapshotHash,"策略 SHA-256":meta.policyHash,
    "采集时间（本地）":timestamp(meta.observedAt),"失效时间（本地）":meta.validUntil.startsWith("0001")?"未知":timestamp(meta.validUntil),
    "策略 / 模式":meta.policy+" / "+meta.policyMode,"命名空间":meta.namespace || "未知"}));
  clearInterval(timer);
  timer=setInterval(updateAge,1000);
  updateAge();
}

async function load(route,params,render,connecting=false) {
  request?.abort();
  const controller=new AbortController();
  request=controller;
  const timeout=setTimeout(()=>controller.abort("timeout"),35000);
  const evidence=route==="assessment"||route==="rejoin";
  const isPlan=route==="planList"||route==="plans"||evidence;
  const args=new URLSearchParams({cluster,...params});
  if (!isPlan && route!=="overview" && meta) {
    args.set("hash",meta.snapshotHash);
    args.set("policyHash",meta.policyHash);
  }
  const path=route==="planList"?"../api/v1/plans?"+new URLSearchParams(params):evidence ? "../api/v1/plans/"+encodeURIComponent(params.name)+"/"+route+"?"+new URLSearchParams({uid:params.uid,hash:params.hash}) : isPlan ? "../plans/"+encodeURIComponent(params.name) : "../api/v1/"+route+"?"+args;
  const output=connecting ? $("login-error") : $("error");
  output.textContent="";
  const pending=el("div","empty","正在查询…");
  if (!connecting) content.append(pending);
  try {
    const response=await fetch(path,{headers:{Authorization:"Bearer "+token},mode:"same-origin",
      credentials:"omit",cache:"no-store",redirect:"error",referrerPolicy:"no-referrer",signal:controller.signal});
    const result=await response.json();
    if (request!==controller) return;
    if (!response.ok) {
      const message=messages[result.error] || (isPlan ? "找不到该计划或计划服务不可用。" : "查询失败，请稍后重试。");
      if (response.status===401||response.status===403) {
        disconnect();
        $("login-error").textContent=message;
      } else output.textContent=message;
      return;
    }
    if (!isPlan) {
      if (result.meta.clusterId!==cluster || route!=="overview" && meta && (result.meta.snapshotHash!==meta.snapshotHash || result.meta.policyHash!==meta.policyHash)) {
        output.textContent="响应与当前集群、快照或策略不一致，请重新连接。";
        return;
      }
      bind(response,result.meta);
    }
    render(isPlan ? result : result.data);
  } catch {
    if (request===controller) output.textContent=controller.signal.aborted?"查询超时，请重试。":"无法读取响应，请检查网络和 Controller 服务。";
  } finally {
    clearTimeout(timeout);
    pending.remove();
    if (connecting) {
      $("connect").disabled=false;
      if ($("workspace").hidden) token="";
    }
  }
}

$("credentials").onsubmit=event=>{
  event.preventDefault();
  if (!window.isSecureContext) {
    $("login-error").textContent="请通过可信 HTTPS 连接。";
    return;
  }
  cluster=$("cluster").value.trim();
  token=$("token").value.trim();
  $("token").value="";
  $("connect").disabled=true;
  load("overview",{},data=>{
    $("workspace").hidden=false;
    $("login").hidden=true;
    overview=data;
    show("overview");
  },true);
};
$("disconnect").onclick=disconnect;
window.addEventListener("pagehide",disconnect);
$("refresh-button").onclick=()=>{
  load("overview",{},data=>{overview=data;show("overview")});
};

function show(key,params={}) {
  const summary=meta?.access==="summary", restricted=summary||meta?.access==="viewer";
  for (const b of document.querySelectorAll("nav [data-page]")) b.hidden=(restricted&&b.dataset.page==="plans")||(summary&&b.dataset.page!=="overview");
  if ((key==="plans"&&restricted)||(summary&&key!=="overview")) return;
  request?.abort();
  request=null;
  for (const button of document.querySelectorAll("nav button")) {
    if (button.dataset.page===key) button.setAttribute("aria-current","page");
    else button.removeAttribute("aria-current");
  }
  $("heading").textContent=sections[key];
  $("error").replaceChildren();
  content.replaceChildren();
  window.scrollTo(0,0);
  if (key==="overview") {
    dashboard(overview);
    if (summary) for (const b of content.querySelectorAll("button")) b.disabled=true;
    return;
  }
  if (key==="trends") return trends(params);
  if (key==="plans"||key==="simulate") return tool(key,params);
  filters(key,params);
  load(key,params,data=>content.append(list(key,data,offset=>show(key,{...params,offset}))));
}

function metric(name,value,note,target,alert=false) {
  const node=button(el("span","row",name,icon(target)),()=>show(target),"metric"+(alert?" alert":""));
  node.append(el("strong","",number(value)),el("small","",note));
  return node;
}
function distribution(data) {
  const chart=svg("svg",{viewBox:"0 0 120 120","aria-hidden":true});
  const legend=el("div","legend");
  const ring={cx:60,cy:60,r:50,fill:"none","stroke-width":12,pathLength:100};
  chart.append(svg("circle",{...ring,stroke:"#edf2f3"}));
  let cursor=0;
  const palette={Serving:"#169782",Syncing:"#d99b23",Offline:"#e3725c",Unknown:"#a2b3bb"};
  for (const [key,title] of Object.entries(statuses)) {
    const count=data.targetStates[key.toLowerCase()];
    const ratio=data.targets?100*count/data.targets:0;
    if (ratio) chart.append(svg("circle",{...ring,stroke:palette[key],"stroke-dasharray":ratio+" "+(100-ratio),
      "stroke-dashoffset":-cursor,transform:"rotate(-90 60 60)"}));
    cursor+=ratio;
    const item=jump(title,"targets",{state:key});
    item.prepend(el("i","dot "+key));
    item.append(el("strong","",number(count)));
    legend.append(item);
  }
  const label=svg("text",{x:60,y:63,"text-anchor":"middle",class:"percentage"});
  label.textContent=data.targets?number(Math.round(1000*data.targetStates.serving/data.targets)/10)+"%":"—";
  const caption=svg("text",{x:60,y:78,"text-anchor":"middle"});
  caption.textContent="服务中";
  chart.append(label,caption);
  const coverage=el("progress","");
  coverage.max=data.positions||1;
  coverage.value=data.usablePositions;
  coverage.setAttribute("aria-label","服务位置指标覆盖率");
  return el("section","panel",el("div","row",el("h2","","Target 状态"),jump("查看详情 →","targets")),
    el("div","chart",chart,legend),el("p","row","服务位置指标覆盖率",el("strong","",pct(data.usablePositions,data.positions))),
    coverage,el("p","",number(data.usablePositions)+" / "+number(data.positions)+" 个服务位置有对齐的指标"));
}
function dashboard(d) {
  const risks=el("section","panel",el("div","row",el("h2","","链风险分布"),jump("全部 "+number(d.findings)+" 项 →","risks")));
  if (!d.findings) risks.append(el("div","empty",d.chains?"当前策略未检出链风险":"没有复制链数据"));
  for (const group of d.riskGroups) {
    const critical=group.severity==="critical";
    const bar=el("progress",group.severity);
    bar.max=d.findings;
    bar.value=group.count;
    const item=button(badge(critical?"严重":"警告",critical?"bad":"caution"),()=>show("risks",{reason:group.reason}),"risk-row link");
    item.append(riskNames[group.reason]||group.reason,el("strong","",number(group.count)),bar);
    risks.append(item);
  }
  const paths=el("div","paths");
  for (const [path,label] of Object.entries({ManagementPath:"管理路径",MetadataPath:"元数据路径",DataPath:"数据路径",ObservabilityPath:"观测路径"})) {
    const match=d.paths.find(p=>p.path===path);
    const item=el("div","",el("strong","",label),state(match?.usableAtCapture ? match.state:"Unknown"),el("small","",path));
    if (match) item.title=(match.usableAtCapture?"":"证据不足或过期 · ")+timestamp(match.observedAt);
    paths.append(item);
  }
  content.append(el("div","stats",
    metric("节点",d.nodes,number(d.targets)+" 个 Target","nodes"),
    metric("复制链",d.chains,number(d.tables)+" 个链表版本","chains"),
    metric("风险链",d.atRiskChains,"占全部复制链 "+pct(d.atRiskChains,d.chains),"risks",d.atRiskChains>0),
    metric("恢复任务",d.recoveries,number(d.unmeasuredSyncs)+" 个同步目标缺少任务","recoveries")),
    el("div","panels",distribution(d),risks),
    el("section","panel",el("div","row",el("h2","","路径健康"),el("p","","快照缺失项 "+number(d.missing))),paths),
    el("div","panel row",el("div","",el("h2","","策略 · "+meta.policy),
      el("p","","最少服务副本 "+d.minServing+" · 要求分散到 "+d.requiredSpread+" · 优先分散到 "+(d.preferredSpread||"未指定"))),
      jump("影响模拟 →","simulate")));
}

function field(placeholder,value="") {
  const node=el("input","");
  node.placeholder=placeholder;
  node.setAttribute("aria-label",placeholder);
  node.value=value;
  node.maxLength=128;
  return node;
}
function select(options,value,label) {
  const node=el("select","");
  node.setAttribute("aria-label",label);
  for (const [key,title] of Object.entries(options)) node.add(new Option(title,key));
  if (value!=null) node.value=value;
  return node;
}
function filters(key,params) {
  const form=el("form","toolbar");
  const opt=key==="targets"?"state":key==="risks"?"severity":null;
  const search=field("搜索 "+(key==="risks"?"复制链":sections[key])+" ID",params.q);
  form.append(search);
  let choice;
  if (opt) {
    choice=select(opt==="state"?{"":"全部状态",...statuses}:{"":"全部级别",critical:"严重",warning:"警告"},params[opt],"筛选");
    form.append(choice);
    choice.onchange=()=>form.requestSubmit();
  }
  form.append(el("button","primary","搜索"));
  const pinned=Object.entries(params).filter(([k])=>!["q","offset",opt].includes(k));
  if (params.q || params[opt] || pinned.length) form.append(jump("重置",key));
  form.onsubmit=event=>{
    event.preventDefault();
    const args=Object.fromEntries(pinned);
    if (search.value.trim()) {delete args.id; args.q=search.value.trim();}
    if (choice?.value) args[opt]=choice.value;
    show(key,args);
  };
  const wrap=el("div","panel stack",form);
  if (pinned.length) wrap.append(el("div","jump",...pinned.map(([key,value])=>badge(key+" = "+value))));
  if (key==="recoveries" && overview.unmeasuredSyncs) wrap.append(el("p","",number(overview.unmeasuredSyncs)+" 个同步目标没有对应任务，无法据此确认全部恢复时间。"));
  content.append(wrap);
}

const headings={
  nodes:["节点 ID","角色","心跳","机架","网络域","Target","配置版本","操作"],
  targets:["Target ID","节点","设备","状态","公开 / 本地","复制链","指标问题"],
  chains:["复制链 ID","版本","有序 Target · 链头 → 链尾","链表 @ 版本","操作"],
  tables:["链表 ID","版本","采集质量","复制链"],
  risks:["级别","复制链 ID","风险类型","依据","说明"],
  recoveries:["任务 ID","源 → 目标","待同步 (B)","有效带宽 (B/s)","恢复时间 (s)","限制 / 瓶颈"],
  simulate:["复制链 ID","失效 Target","剩余服务数","低于策略"]
};
function estimate(value) {
  if (!value?.known) return "未知";
  return number(value.lower??0)+(value.upper===value.lower?"":" – "+number(value.upper??0));
}
function cells(key,x) {
  switch(key) {
    case "nodes": return [jump(x.id,"targets",{node:x.id}),x.role,state(x.status),x.rack,x.networkDomain,x.targets,x.configVersion,x.targets?jump("模拟维护","simulate",{id:x.id}):"—"];
    case "targets":return [jump(x.id,"chains",{target:x.id}),jump(x.nodeId,"simulate",{action:"EvaluateMaintenanceBatch",id:x.nodeId}),x.device?jump(x.device,"simulate",{action:"FailSSD",id:x.device}):"未知",state(x.state),(x.rawPublicState||"未知")+" / "+(x.rawLocalState||"未知"),x.chains,x.metricIssue||"—"];
    case "tables":return [jump(x.id,"chains",{table:x.id+"@"+x.version}),x.version,x.complete?"完整":"不完整",x.chains];
    case "chains":{
      const members=el("div","jump");
      x.orderedTargetIds.forEach((id,i)=>{
        if (i) members.append("→");
        members.append(jump(id,"targets",{id}),state(x.states[i]));
      });
      return [x.id,x.version,members,x.tables?.join(", ")||"—",jump("查看风险","risks",{chain:x.id})];
    }
    case "risks":return [x.severity==="critical"?badge("严重","bad"):badge("警告","caution"),jump(x.chainId,"chains",{id:x.chainId}),x.reason,x.evidence.join(", "),x.summary];
    case "recoveries":return [x.id,x.source+" → "+x.destination,x.pendingBytes==null?"未知":BigInt(x.pendingBytes).toLocaleString("zh-CN"),estimate(x.estimate?.effectiveBandwidthBps),estimate(x.estimate?.recoverySeconds),
      x.unavailable||[...(x.estimate?.limitations||[]),...(x.estimate?.bottlenecks||[])].join(" · ")||"—"];
    case "simulate":return [jump(x.chainId,"chains",{id:x.chainId}),x.failedTargetIds.join(", "),x.remainingStates.serving,x.belowPolicy?badge("是","bad"):"否"];
  }
}
function table(titles,rows) {
  const body=el("tbody","");
  for (const row of rows) {
    body.append(el("tr","",...row.map(cell=>el("td",typeof cell==="string"&&cell.length>35?"wrap":"",cell==null||cell===""?"未知":cell))));
  }
  return el("div","scroll",el("table","",el("thead","",el("tr","",...titles.map(title=>el("th","",title)))),body));
}
function list(key,page,go) {
  const {offset,total,items,limit}=page;
  const previous=button("上一页",()=>go(Math.max(offset-limit,0)),"");
  const next=button("下一页",()=>go(offset+limit),"");
  previous.disabled=offset===0;
  next.disabled=offset+items.length>=total;
  return el("div","panel list",table(headings[key],items.map(item=>cells(key,item))),
    items.length?null:el("div","empty","没有匹配的数据"),
    el("div","pager",number(total)+" 条 · 第 "+number(1+Math.floor(offset/limit))+" 页",el("div","row",previous,next)));
}

function tool(key,params) {
  const sim=key==="simulate";
  const input=field(sim?"资源 ID":"维护计划名称",params.id);
  input.required=true;
  const form=el("form","toolbar");
  const choice=select(actions,params.action,"模拟动作");
  const submit=el("button","primary",sim?"运行模拟":"查询计划");
  const secondary=field("额外故障节点（可选）",params.secondary);
  const size=field("每批最多节点数",params.maxBatch||"4");
  size.type="number";size.min=1;size.max=8;size.required=true;
  const arrange=button("排批与比较",()=>reviewSchedule(result,{id:input.value.trim(),secondary:secondary.value.trim(),maxBatch:size.value}),"needs-fresh");
  if (sim) {
    form.append(choice);submit.id="run";
    choice.onchange=()=>{
      const batch=choice.value==="EvaluateMaintenanceBatch";
      secondary.hidden=!batch;
      size.hidden=arrange.hidden=!batch||meta.access!=="operator";
      size.disabled=size.hidden;
      input.placeholder=batch?"节点 ID，用英文逗号分隔":"资源 ID";
      input.maxLength=batch?512:128;
    };
    choice.onchange();
  }
  else {
    input.pattern="[a-z0-9]([a-z0-9.\\-]*[a-z0-9])?";
    input.maxLength=253;
  }
  form.append(input);
  if(sim) form.append(secondary,size,arrange);
  form.append(submit);
  const result=el("div","stack");
  const note=sim?"批次维护可同时选择多个节点，额外故障单独评估。模拟不会创建计划或修改集群。":
    "查询命名空间 "+(meta.namespace||"（当前）")+" 中计划的最新状态。该计划可能属于其他集群或快照。";
  content.append(el("div","panel stack",el("p","",note),form),result);
  updateAge();
  form.oninput=()=>{
    request?.abort();
    request=null;
    result.replaceChildren();
    $("error").replaceChildren();
  };
  function run(offset,pinned) {
    result.replaceChildren();
    const id=input.value.trim();
    const args=sim?{action:choice.value,id,offset}:{name:id};
    if (sim && !secondary.hidden && secondary.value.trim()) args.secondary=secondary.value.trim();
    load(key,args,data=>{
      if (sim) simulation(result,data,run);
      else if (data.uid && data.binding?.planUID && data.uid!==data.binding.planUID || pinned && (pinned.namespace!==data.namespace||data.namespace!==meta.namespace||data.name!==id||
          !pinned.uid||pinned.uid!==data.uid||(pinned.analysisHash||"")!==(data.analysisArtifactHash||""))) {
        result.append(badge("计划已被替换或评估发生变化，请重新浏览列表","bad"));
      } else plan(result,data,id);
    });
  }
  form.onsubmit=event=>{event.preventDefault();run(0);};
  if (sim && params.run && meta.canSimulate && !expired()) run(0);
  if (!sim) {
    const panel=el("section","panel stack");
    const browse=cursor=>load("planList",cursor?{continue:cursor}:{},data=>{
      panel.replaceChildren(el("h2","","命名空间 · "+data.namespace),table(["名称","集群引用","动作","阶段","基线"],data.items.map(p=>[
        button(p.name,()=>{input.value=p.name;run(0,{...p,namespace:data.namespace});}),p.clusterRef,p.actionType,state(p.phase),p.snapshotHash===meta.snapshotHash?"当前":"其他版本"
      ])));
      if (data.continue) panel.append(button("下一页",()=>browse(data.continue)));
    });
    form.append(button("浏览计划",()=>browse("")));
    content.append(panel);
  }
}
function simulation(result,data,run) {
  const stages=data.maintenance?.stages||[];
  const checks=data.checks.filter(check=>!stages.some(stage=>stage.name===check.dimension));
  const lines=[...stages,...checks].map(item=>[item.name||item.dimension,state(item.status),item.reasons?.join(" · ")||"—"]);
  const stress=data.maintenance?.secondaryProjection;
  if (stress) lines.push(["额外故障 · "+stress.node,stress.feasibleByModel?"通过":"阻断",stress.checks.flatMap(c=>c.reasons||[]).join(" · ")||"—"]);
  const counts={"失效 Target":data.failedTargets,"受影响复制链":data.affectedChains,"受影响链表":data.affectedTables,
    "风险链变化":number(data.atRiskBefore)+" → "+number(data.atRiskAfter)};
  if (stress) Object.assign(counts,{"额外失效 Target":stress.additionalTargets,"新增受影响链":stress.additionalChains});
  if (data.maintenance) counts["链头或链尾受影响"]=data.maintenance.roleRisks;
  result.append(el("section","panel",el("div","row",el("h2","",actions[data.action.type]+" · "+(data.action.nodeIDs?.join(", ")||data.action.resourceId)),
    data.feasibleByModel?badge("模型可行","good"):badge("模型未通过","bad")),facts(counts)),
    el("div","panel list",table(["阶段 / 检查项","结果","依据"],lines)),
    el("h2","","受影响复制链"),list("simulate",data.impacts,run));
}
function plan(result,data,name) {
  const verified=value=>value===true?"是":value===false?"否":"未记录";
  result.append(el("section","panel",el("div","row",el("h2","","计划状态"),state(data.phase)),
    facts({"受影响复制链":data.affected?.chains,"受影响 Target":data.affected?.targets,
      "模型可行":verified(data.feasibleByModel),"人工审批":verified(data.approval?.approvedByHuman),
      "管理端接受":verified(data.acceptedByMgmtd),"集群已观察":verified(data.observedInCluster),
      "性能验证":verified(data.performanceValidated),"分析 SHA-256":data.analysisArtifactHash})));
  if (data.snapshot) {
    result.append(el("section","panel stack",el("h2","","输入与证据时间"),
      facts({"集群引用":data.clusterRef,"动作":data.actionType,"基线":data.snapshot.hash===meta.snapshotHash?"与当前一致":"与当前不同",
        "策略":data.binding?.policyHash ? (data.binding.policyHash===meta.policyHash?"与当前一致":"与当前不同"):"未知",
        "观测":timestamp(data.snapshot.observedAt),"建议截止":data.validUntilUnix?timestamp(new Date(data.validUntilUnix*1000)):"未知",
        "批准":data.approval?.approvedAt?timestamp(data.approval.approvedAt):"未批准","基线 SHA-256":data.snapshot.hash})));
  }
  if (data.batchNodes?.length) result.append(facts({"维护节点":data.batchNodes.join(", "),"额外故障":data.secondaryNode||"无"}));
  if (data.batchNodes?.length && data.clusterId===cluster && data.namespace===meta.namespace && data.uid &&
      data.actionType==="EvaluateMaintenanceBatch" && (!data.binding?.planUID||data.binding.planUID===data.uid)) {
    const review=el("div","stack");
    const refresh=button("按当前快照重新排批",()=>{
      review.replaceChildren();
      load("overview",{},snapshot=>{
        overview=snapshot;
        if(!meta.canSimulate||expired()||meta.namespace!==data.namespace) {
          review.append(badge("当前采集或策略不可用，请重新采集","bad"));return;
        }
        if(data.batchNodes.some(node=>node.includes(","))) {
          review.append(badge("节点名称含逗号，请使用 CLI 逐项指定","caution"));return;
        }
        const atMost=Math.min(data.batchNodes.length,8);
        const args={id:data.batchNodes.join(","),secondary:data.secondaryNode,maxBatch:atMost};
        reviewSchedule(review,args,data);
      });
    });
    result.append(el("section","panel stack",refresh,review));
  }
  if (data.phase==="Simulated" && data.binding?.planUID && data.analysisArtifactHash) {
    const details=el("div","stack");
    const open=button("查看审批前检查",()=>{
      details.replaceChildren();
      load("assessment",{name,uid:data.binding.planUID,hash:data.analysisArtifactHash},v=>{
        if(v.planUID!==data.binding.planUID||v.analysisHash!==data.analysisArtifactHash||v.snapshotHash!==data.snapshot?.hash||v.policyHash!==data.binding.policyHash) {
          $("error").textContent="评审依据已变化，请重新读取计划。";
          return;
        }
        const rows=checks=>checks.map(c=>[c.name||c.dimension,state(c.status),c.reasons?.join(" · ")||"—"]);
        const secondary=v.maintenance?.secondaryProjection;
        details.append(table(["主场景与联合检查","结论","依据"],rows([...(v.maintenance?.stages||[]),...v.checks])));
        if(secondary) details.append(facts({"额外故障节点":secondary.node,"新增失效 Target":secondary.additionalTargets,"新增受影响链":secondary.additionalChains}),
          table(["额外故障检查","结论","依据"],rows(secondary.checks)),
          table(["模型","读峰值 B/s","写峰值 B/s","利用率上界"],(secondary.peaks||[]).map(p=>[p.model,number(p.peakReadBps),number(p.peakWriteBps),number(p.peakUtilization)])));
      });
    });
    result.append(el("section","panel stack",open,details));
  }
  if (data.approval?.approvedByHuman && data.binding?.planUID && data.analysisArtifactHash && data.batchNodes?.length) {
    const check=el("button","primary","复核批准批次的恢复状态");
    const details=el("div","stack");
    result.append(el("div","panel stack",check,details));
    check.onclick=()=>{
      details.replaceChildren();
      load("rejoin",{name,uid:data.binding.planUID,hash:data.analysisArtifactHash},v=>{
        const checks=Array.isArray(v.checks)?v.checks:[];
        const observed=(!v.beforeObservedAt && !v.afterObservedAt) ||
          Date.parse(v.beforeObservedAt)<Date.parse(v.afterObservedAt) && Date.parse(v.afterObservedAt)<Date.parse(v.validUntil);
        const failed=checks.filter(c=>!["Pass","NotApplicable"].includes(c.status));
        const valid=observed && v.planUID===data.binding.planUID && v.analysisHash===data.analysisArtifactHash &&
          (!data.snapshot || data.snapshot.hash===v.beforeHash) && (!data.binding.policyHash || data.binding.policyHash===v.policyHash) &&
          [v.beforeHash,v.afterHash,v.policyHash,v.analysisHash].every(x=>/^sha256:[a-f0-9]{64}$/.test(x)) &&
          v.beforeHash!==v.afterHash && Number.isFinite(Date.parse(v.validUntil)) && typeof v.rejoined==="boolean" &&
          new Set(checks.map(c=>c.dimension)).size===checks.length && checks.every(c=>
            ["Blocked","Unknown"].includes(c.status) || (!c.reasons?.length && (c.status==="Pass" ||
              c.status==="NotApplicable" && ["Recovery","AffectedChains"].includes(c.dimension)))) &&
          JSON.stringify(v.nodes)===JSON.stringify(data.batchNodes) && v.rejoined===(!failed.length && !v.reasons?.length) &&
          (["Snapshot","Topology","ManagementPath","MetadataPath","DataPath","ObservabilityPath","Traffic","AffectedChains","Recovery"].every(d=>checks.some(c=>c.dimension===d)));
        if(!valid) {details.append(badge("复核响应与计划不一致","bad"));return;}
        const verdict=badge(v.rejoined?"满足":"未满足",v.rejoined?"good":"bad");
        verdict.id="rejoin-result";
        verdict.dataset.until=String(Date.parse(v.validUntil));
        const reasons=[...(v.reasons||[]),...failed.flatMap(c=>c.reasons?.length?c.reasons:[c.dimension])];
        details.append(el("div","row",el("h3","","当前恢复条件"),verdict),
          facts({"核验节点":v.nodes.join(", "),"原快照":v.beforeHash,"原观测时间":v.beforeObservedAt?timestamp(v.beforeObservedAt):"未记录",
            "新快照":v.afterHash,"新观测时间":v.afterObservedAt?timestamp(v.afterObservedAt):"未记录","有效期":timestamp(v.validUntil),"原因":reasons.join(" · ")||"—"}),
          table(["检查项","结论","依据"],checks.map(c=>[c.dimension,state(c.status),c.reasons?.join(" · ")||"—"])));
        updateAge();
      });
    };
  }
  if (data.risks?.length) result.append(el("div","panel list",table(["级别","风险","说明"],data.risks.map(r=>[r.severity,r.reason,r.summary]))));
  if (data.conditions?.length) result.append(el("div","panel list",table(["条件","状态","原因","最近变化"],data.conditions.map(c=>[c.type,c.status,c.reason,timestamp(c.lastTransitionTime)]))));
}
navigation();

function trends(params) {
  const form=el("form","toolbar");
  const fields={before:field("较早的快照 SHA-256",params.before),node:field("推演故障节点",params.node),workload:field("作业 ID",params.workload)};
  const mode=select({all:"所有作业",affected:"只看推演受影响作业"},params.affectedOnly?"affected":"all","作业范围");
  form.append(...Object.values(fields),mode,el("button","primary","重新比较"));
  form.onsubmit=event=>{
    event.preventDefault();
    const next={};
    for (const [key,input] of Object.entries(fields)) if (input.value.trim()) next[key]=input.value.trim();
    if (mode.value==="affected") next.affectedOnly="true";
    show("trends",next);
  };
  const directory=el("div","stack");
  const until=field("截止时间");
  until.type="datetime-local";
  function browse(cursor) {
    const args={limit:10};
    if(cursor)args.cursor=cursor;
    else if(until.value)args.until=new Date(until.value).toISOString();
    load("snapshots",args,page=>{
      directory.replaceChildren(table(["采集完成时间","配置","采集结果","摘要","作为对照"],page.items.map(x=>[
        timestamp(x.createdAt),x.configVersion,x.complete?"完整":"不完整",x.hash,
        x.hash===meta.snapshotHash?"当前快照":button("选择",()=>{fields.before.value=x.hash;directory.replaceChildren();form.requestSubmit();})
      ])));
      if(page.next)directory.append(button("更早的快照",()=>browse(page.next)));
    });
  }
  content.append(el("section","panel stack",el("div","toolbar",until,button("浏览保留快照",()=>browse())),directory));
  content.append(el("section","panel stack",el("p","","按当前策略重算。可填写更早的同集群快照进行比较。节点故障推演描述链表暴露范围，时间重叠不能验证故障原因。"),form));
  load("trends",params,data=>{
    const rows=data.frames.map(x=>[timestamp(x.observedAt),x.configVersion,number(x.atRiskChains),number(x.recoveryTasks),number(x.maxRecoverySeconds),
      number(x.peakReadBps),number(x.peakWriteBps),x.complete?"完整":x.missingReasons?.join(" · ")||"证据不足",x.versionChanges?.map(change=>change==="TrafficWindowNotAdvanced"?"流量窗口未前移，不能计算变化":change).join(" · ")||"—"]);
    const latest=data.frames.at(-1);
    content.append(el("section","panel stack",el("h2","","观测与风险"),facts({"重算策略":data.policyName,"策略 SHA-256":data.policyHash,
      "当前风险链":latest.atRiskChains,"风险链变化":latest.delta?.atRiskChains??"不可比较","待核实发现":latest.unconfirmedFindings}),
      table(["观测时间","配置版本","风险链","恢复任务","最长恢复估计 (秒)","峰值读 (B/s)","峰值写 (B/s)","证据","版本变化"],rows)));
    const exposure={Exposed:"推演受影响",NotExposed:"推演未受影响",Unknown:"未知",NotRequested:"未推演"};
    const slo={NotBreached:"未违反",Breached:"违反",Missing:"字段缺失",Null:"空值"};
    const overlap={Observed:"同时出现",NoOverlap:"无重叠",NoBreach:"未违反 SLO",Unknown:"未知"};
    const pager=el("div","row");
    if (data.options.offset>0) pager.append(button("上一页",()=>show("trends",{...params,offset:Math.max(0,data.options.offset-data.options.limit)})));
    if (data.frames.some(x=>x.nextOffset||x.deviceDifferenceCount>data.options.offset+data.options.limit)) pager.append(button("下一页",()=>show("trends",{...params,offset:data.options.offset+data.options.limit})));
    for (const x of data.frames) {
      if (x.deviceDifferences?.length) {
        const location=y=>y?[y.nodeId,y.diskIndex??"未知",y.deviceId||"未知"].join(" / "):"—";
        content.append(el("section","panel stack",el("h2","","磁盘映射变动与缺项 · "+timestamp(x.observedAt)),
          table(["Target","原因","原节点 / 盘位 / 设备","现节点 / 盘位 / 设备"],x.deviceDifferences.map(d=>[d.targetId,d.reason,location(d.before),location(d.after)]))));
      }
      const jobs=x.workloads.map(w=>[jump(w.id,"trends",{...params,offset:0,workload:w.id}),w.kind,w.mapping==="Trusted"?jump(w.chainTableId+"@"+w.tableVersion,"chains",{table:w.chainTableId+"@"+w.tableVersion}):w.reason||"未知",
        timestamp(w.windowStart)+" – "+timestamp(w.windowEnd),number(w.observedP99Ms),slo[w.sloStatus]||"未知",overlap[w.coOccurrence],exposure[w.exposure],number(w.affectedChains)]);
      content.append(el("section","panel stack",el("h2","","作业影响 · "+timestamp(x.observedAt)),
        facts({"作业数":x.workloadStatus==="Unavailable"?"未采集":x.workloadCount,"映射未知":x.unknownMappings,"推演受影响":x.exposureStatus==="Projected"?x.affectedWorkloads:data.options.nodeId?"未知":"未推演","因果关系":"未知"}),
        jobs.length?table(["作业","类型","链表与版本","观测窗口","P99 (ms)","SLO","与 SLO 异常重叠","节点推演","涉及链数"],jobs):el("p","","当前页无匹配的作业记录。")));
    }
    content.append(pager);
  });
}

function reviewSchedule(host,params,previous) {
  host.replaceChildren();
  const args={id:params.id,maxBatch:params.maxBatch};
  if(params.secondary) args.secondary=params.secondary;
  if(!args.id||args.id.split(",").length>8||args.id.length>512||!(/^[1-8]$/).test(args.maxBatch)){
    host.append(badge("在线排批支持 1 至 8 个节点，ID 合计最多 512 字符。更大批次请使用 CLI。","caution"));return;
  }
  load("schedule",args,report=>{
    const accepted=report.batches||[], rejected=report.blocked||[];
    const summary=el("section","panel stack",el("h2","",previous?"原计划与当前排批":"排批结果"));
    if(previous){
      summary.append(table(["依据","原计划","本次评估"],[
        ["快照",previous.snapshot?.hash,report.snapshotHash],["策略",previous.binding?.policyHash,report.policyHash],
        ["维护节点",previous.batchNodes.join(", "),accepted.map(b=>b.nodes.join(", ")).join(" / ")||"无可行批次"],
        ["状态",previous.phase,report.complete?"完整":"有阻断或未评估节点"],
        ["审批",previous.approval?.approvedByHuman?"已批准":"未批准","需单独提交并审批"]
      ]));
    }
    summary.append(facts({"可行批次":accepted.length,"阻断":rejected.length,"未评估节点":report.budgetExhaustedNodes?.join(", ")||"无",
      "模拟次数":report.evaluations,"有效期":timestamp(report.validUntil),"排批摘要":report.scheduleHash}),
      el("p","","按当前快照独立评估每批。进入下一批前需重新观测、推演和审批。"));
    if(report.splits?.length)summary.append(table(["拆分前节点","原因"],report.splits.map(x=>[x.nodes.join(", "),x.reason])));
    host.append(summary);
    for(const [i,b] of [...accepted,...rejected].entries()) {
      const ok=i<accepted.length;
      const panel=el("section","panel stack",el("div","row",el("h3","",b.nodes.join(", ")),badge(ok?"模型可行":"模型阻断",ok?"good":"bad")),
        facts({"受影响链":b.affectedChains,"链头或链尾风险":b.roleRisks,"同批共享链":b.sharedChains,"额外故障":b.secondary?.node||(args.secondary?"主场景阻断，未评估":"无")}),
        table(["阶段","结果","依据"],[...b.stages,...(b.secondary?.checks||[])].map(c=>[c.name||"额外故障 · "+c.dimension,state(c.status),c.reasons?.join(" · ")||"—"])),
        jump("查看受影响链","simulate",{action:"EvaluateMaintenanceBatch",id:b.nodes.join(","),secondary:args.secondary,run:true}));
      if(b.secondary) panel.append(facts({"额外失效 Target":b.secondary.additionalTargets,"新增受影响链":b.secondary.additionalChains}),
        table(["额外故障模型","读峰值 B/s","写峰值 B/s","利用率上界"],(b.secondary.peaks||[]).map(p=>[p.model,number(p.peakReadBps),number(p.peakWriteBps),number(p.peakUtilization)])));
      if(b.roleAlternative) roleReview(panel,b.roleAlternative);
      if(ok && report.canDraft) {
        const draft=el("div","draft stack");
        const generate=button("生成待审计划",()=>{
          draft.replaceChildren();
          load("schedule",{...args,batch:i+1,scheduleHash:report.scheduleHash},cr=>{
            if(cr.kind!=="StorageMaintenancePlan"||cr.metadata?.namespace!==meta.namespace||!cr.metadata?.generateName||cr.metadata?.uid||cr.status||
              cr.spec?.approval?.required!==true||cr.spec.approval.approved||cr.spec.snapshot?.hash!==report.snapshotHash||cr.spec.policyRef!==meta.policy||
              JSON.stringify(cr.spec.action?.nodeIDs)!==JSON.stringify(b.nodes)||(cr.spec.action?.secondaryNodeID||"")!==(args.secondary||"")) {
              $("error").textContent="草案与评估不一致，请重新排批。";return;
            }
            const text=JSON.stringify(cr,null,2);
            draft.append(el("p","","草案尚未提交。由有权限的操作者创建新对象并按新 UID 复核，旧审批不沿用。"),
              el("pre","",text),button("下载 JSON",()=>{
                if(expired()||!meta.canSimulate)return;
                const link=el("a","");link.href=URL.createObjectURL(new Blob([text],{type:"application/json"}));
                link.download="maintenance-batch-"+(i+1)+".json";link.click();
                setTimeout(()=>URL.revokeObjectURL(link.href),1000);
              }));
            updateAge();
          });
        },"needs-fresh");
        panel.append(generate,draft);
      } else if(ok) panel.append(badge("未绑定已观测的策略，无法生成计划","caution"));
      host.append(panel);
    }
    updateAge();
  });
}

function roleReview(panel,alt) {
  const path=ids=>ids?.join(" → ")||"未知";
  const delta=(before,after)=>number(before)+" → "+number(after);
  panel.append(el("h3","","角色候选比较"),
    facts({"筛查":alt.status,"涉及链":alt.totalChains,"未评估链":alt.unevaluatedChains,"拒绝链":alt.rejectedChains,"不完整推演":alt.incompleteProjections}),
    el("p","","仅比较现有成员的顺序。迁移成本、实测恢复时间和性能均未知。"),
    table(["链 / 角色","当前顺序","候选一","候选二","限制"],(alt.groups||[]).flatMap(g=>g.conflicts.map(x=>[
      jump(x.chainId+" / "+g.role,"chains",{id:x.chainId}),path(x.current),path(x.swap),path(x.alternate),x.reason||x.detail||"—"
    ]))));
  if(alt.nextOffset) panel.append(el("p","","仅展示前 12 条冲突，完整列表可用 CLI 分页查看。"));
  for(const c of alt.candidates||[]){
    panel.append(el("h3","",c.order+" · "+c.status+" · "+c.changedPositions+" 处位置变更"),
      table(["模型","读峰值 B/s","写峰值 B/s","利用率上界"],(c.readChanges||[]).map(x=>[
        x.model,delta(x.originalPeakReadBps,x.candidatePeakReadBps),delta(x.originalPeakWriteBps,x.candidatePeakWriteBps),delta(x.originalPeakUtilization,x.candidatePeakUtilization)
      ])));
    if(c.secondary)panel.append(facts({"额外故障":c.secondary.node,"压力推演":c.secondary.feasibleByModel?"通过":"阻断"}));
    for(const item of [...(c.checks||[]),...(c.secondary?.checks||[])]) if(item.reasons?.length)panel.append(el("p","",item.dimension+" · "+item.reasons.join(" · ")));
  }
}
