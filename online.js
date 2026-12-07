// משחק אונליין. הודעות עוברות מוצפנות (AES-GCM) דרך שרת MQTT ציבורי; המפתח נגזר מהקוד שבקישור.
const BROKER="wss://broker.emqx.io:8084/mqtt";
const app=document.getElementById("app"), $=s=>app.querySelector(s);
const esc=s=>String(s).replace(/[&<>"']/g,c=>"&#"+c.charCodeAt(0)+";");
const load=(k,d)=>{try{return JSON.parse(localStorage.getItem(k))??d}catch{return d}};
const store=(k,v)=>{try{localStorage.setItem(k,JSON.stringify(v))}catch{}};
const rnd=n=>Array.from(crypto.getRandomValues(new Uint8Array(n)),b=>"abcdefghjkmnpqrstuvwxyz23456789"[b%31]).join("");
const IDX=new Map(ALL.map((w,i)=>[w,i]));

let me=load("bm-id",null); if(!me){me=rnd(10);store("bm-id",me)}
let room=location.hash.slice(1), G=null, P={}, mine=null, client, key, base, live=false, missing=false;
let deadline=0, lockUntil=0, audio, lastSec, notice="";

/* ---------- חיבור ---------- */
const hash=async s=>new Uint8Array(await crypto.subtle.digest("SHA-256",new TextEncoder().encode(s)));
async function seal(o){const iv=crypto.getRandomValues(new Uint8Array(12)),c=new Uint8Array(await crypto.subtle.encrypt({name:"AES-GCM",iv},key,new TextEncoder().encode(JSON.stringify(o))));const r=new Uint8Array(12+c.length);r.set(iv);r.set(c,12);let t="";for(const x of r)t+=String.fromCharCode(x);return btoa(t)}
async function unseal(b){b=Uint8Array.from(atob(new TextDecoder().decode(b)),c=>c.charCodeAt(0));return JSON.parse(new TextDecoder().decode(await crypto.subtle.decrypt({name:"AES-GCM",iv:b.slice(0,12)},key,b.slice(12))))}
const pub=async(topic,o)=>{const b=await seal(o);if(client?.connected)client.publish(base+topic,b,{qos:1})};

async function connect(){
  key=await crypto.subtle.importKey("raw",await hash("key:"+room),"AES-GCM",false,["encrypt","decrypt"]);
  base="bamilim/"+[...(await hash("topic:"+room)).slice(0,16)].map(x=>x.toString(16).padStart(2,"0")).join("");
  client=mqtt.connect(BROKER,{clientId:"bm"+rnd(16),keepalive:20,reconnectPeriod:1500,queueQoSZero:false,resubscribe:false,
    will:{topic:base+"/p/"+me,payload:await seal({off:true}),qos:1}});
  client.on("connect",()=>client.subscribe(base+"/#",{qos:1},()=>{
    if(mine)announce();
    // השרת לא שומר כלום: מבקשים את מצב המשחק מהשחקנים המחוברים
    pub("/q",{id:me});setTimeout(()=>{if(!G)pub("/q",{id:me})},2500);
    const before=G&&G.rev;
    setTimeout(()=>{live=true;if(G&&G.rev===before)sendState();if(G&&mine)shareSeen();render()},1200);
    setTimeout(()=>{if(!G){missing=true;render()}},6000);
  }));
  client.on("close",()=>{live=false;render()});
  client.on("message",async(t,b)=>{let o;try{o=await unseal(b)}catch{return} t===base+"/q"?o.id!==me&&(mine&&announce(),G&&live&&sendState()):t===base+"/u"?G&&o.resets===(G.resets||0)&&Array.isArray(o.used)&&merge(o.used):t===base+"/s"?gotState(o):t.startsWith(base+"/p/")&&gotPlayer(t.slice(base.length+3),o)});
}
document.addEventListener("visibilitychange",()=>{if(!document.hidden&&client&&!client.connected)client.reconnect()});

function gotState(o){
  if(G&&!(o.rev>G.rev||(o.rev===G.rev&&o.by>G.by)))return;
  const was=G; G=o; missing=false; if(was&&(o.resets||0)>(was.resets||0))store("bm-used",[]); was&&(o.resets||0)===(was.resets||0)?merge(was.used):remember();
  deadline=Date.now()+o.left;
  if(was&&o.phase==="play"&&was.phase==="play"&&o.log.length>was.log.length)beep(o.log.at(-1).ok?880:260);
  if(was&&o.phase==="last"&&was.phase==="play"){beep(180,.7);navigator.vibrate?.(400)}
  render();
}
function gotPlayer(id,o){
  if(id===me){if(o.off&&mine)announce();return}
  if(o.off){if(P[id])P[id].on=false} else {
    P[id]={name:String(o.name).slice(0,18),team:o.team,joined:o.joined,on:true};
  }
  render();
}
function announce(){mine.on=true;P[me]=mine;pub("/p/"+me,mine)}
function remember(){
  store("bm-room-"+room,{...G,savedAt:Date.now()});
  const u=new Set(load("bm-used",[]));G.used.forEach(i=>{if(ALL[i]){u.delete(ALL[i]);u.add(ALL[i])}});store("bm-used",[...u]);
}
// כל שחקן מוסיף לחדר את המילים שהוא כבר ראה
function merge(list){const s=new Set(G.used);G.used=[...new Set(list)].filter(i=>Number.isInteger(i)&&i>=0&&!s.has(i)).concat(G.used);remember()}
const shareSeen=()=>pub("/u",{resets:G.resets||0,used:load("bm-used",[]).map(w=>IDX.get(w)).filter(i=>i!==undefined)});
const left=()=>G.paused||G.phase!=="play"?G.left:Math.max(0,deadline-Date.now());
function sendState(){pub("/s",{...G,left:left()})}
// כל שינוי במשחק עובר מכאן
function change(fn){
  if(!live||!client?.connected)return;
  G.left=left(); fn(G); G.rev++; G.by=me; deadline=Date.now()+G.left; remember(); sendState(); render();
}

/* ---------- חוקי המשחק ---------- */
const team=()=>G.teams[G.turn%G.teams.length];
const members=t=>Object.entries(P).filter(([,p])=>p.on&&p.team===t).sort((a,b)=>a[1].joined-b[1].joined||(a[0]<b[0]?-1:1)).map(([id])=>id);
const nextUp=()=>{const m=members(team());return m.length?m[Math.floor(G.turn/G.teams.length)%m.length]:null};
const nameOf=id=>P[id]?.name||"המסבירים";
const control=()=>G.explainer===me||!P[G.explainer]?.on;
const points=()=>G.log.reduce((n,x)=>n+(x.ok?1:G.penalty?-1:0),0);
const topScore=()=>Math.max(...G.teams.map(t=>G.scores[t]||0));
function draw(g){
  const all=[...new Set(g.packs.flatMap(k=>PACKS[k].words))].map(w=>IDX.get(w)); let used=new Set(g.used), pool=all.filter(i=>!used.has(i));
  // נגמרו המילים החדשות: חוזרים רק לאלה שהופיעו מזמן
  if(!pool.length){const s=new Set(all);pool=g.used.filter(i=>s.has(i));pool=pool.slice(0,Math.ceil(pool.length/4))}
  const i=pool[Math.floor(Math.random()*pool.length)]; g.word=ALL[i]; g.used=g.used.filter(x=>x!==i); g.used.push(i);
}
function beep(f,d=.1){
  try{ audio??=new (window.AudioContext||webkitAudioContext)(); audio.resume();
    const o=audio.createOscillator(),g=audio.createGain(),t=audio.currentTime;
    o.frequency.value=f;o.type="triangle";g.gain.setValueAtTime(.2,t);g.gain.exponentialRampToValueAtTime(.001,t+d);
    o.connect(g).connect(audio.destination);o.start(t);o.stop(t+d);}catch{}
}
function newGame(g){g.scores={};g.turn=0;g.log=[];g.word=null;g.bonus=null;g.explainer=null}
function answer(ok){
  if(G.phase!=="play"||G.explainer!==me||G.paused||Date.now()<lockUntil||left()<=0)return;
  lockUntil=Date.now()+250; beep(ok?880:260); change(g=>{g.log.push({w:g.word,ok});draw(g)});
}
let beat=0;
setInterval(()=>{
  if(!G||G.phase!=="play"||!$(".fill"))return; paintTime();
  if(G.paused)return; const l=left(),sec=Math.ceil(l/1000);
  if(sec!==lastSec){if(sec<=5&&sec>0)beep(440,.07);lastSec=sec}
  if(!control())return;
  if(l<=0){if(live){lockUntil=Date.now()+700;beep(180,.7);navigator.vibrate?.(400);change(g=>{g.phase="last";g.left=0})}}
  else if(G.explainer===me&&Date.now()-beat>5000){beat=Date.now();change(()=>{})}
},100);

/* ---------- מסכים ---------- */
const link=()=>location.href.split("#")[0]+"#"+room;
const pts=n=>n===1?"נקודה אחת":n===-1?"מינוס נקודה":n<0?`מינוס ${-n} נקודות`:`${n} נקודות`;
const board=()=>G.teams.map(t=>`<div class="score" style="--c:${COLORS[t]}"><span class="n">${NAMES[t]}</span><div class="bar"><i style="width:${Math.min(100,(G.scores[t]||0)/G.target*100)}%"></i></div><strong>${+(G.scores[t]||0)}</strong></div>`).join("");
const seg=(k,opts)=>`<div class="seg">${opts.map(([v,l])=>`<button data-a="set" data-k="${k}" data-v="${v}" aria-pressed="${G[k]===v}">${l}</button>`).join("")}</div>`;
const shareBox=()=>`<div class="two"><button class="alt" data-a="copy">${notice||"העתקת קישור"}</button><a class="alt" target="_blank" rel="noopener" href="https://wa.me/?text=${encodeURIComponent("בואו לשחק במילים אחרות: "+link())}">שליחה בוואטסאפ</a></div>`;
const squads=()=>G.teams.map(t=>`<div class="squad" style="--c:${COLORS[t]}"><b>${NAMES[t]}</b><span class="soft">${members(t).map(id=>esc(P[id].name)+(id===me?" (אני)":"")).join(", ")||"עדיין אין שחקנים"}</span>${mine?.team===t?"":`<button data-a="team" data-v="${t}">הצטרפות ל${NAMES[t]}</button>`}</div>`).join("");

const VIEWS={
home:()=>`<div class="wrap"><div class="grow"></div><header><h1>במילים אחרות</h1><p class="soft">מסבירים, מנחשים, ולא אומרים את המילה. כל אחד מהבית שלו, יחד בשיחת וידאו.</p></header><div class="grow"></div><div><button class="main" data-a="create">פתיחת חדר</button><p style="height:10px"></p><a class="alt" href="local.html">משחק בטלפון אחד</a><button class="ghost" data-a="resetwords">${wordsReset||"איפוס המילים שכבר הופיעו"}</button></div></div>`,
wait:()=>`<div class="wrap"><div class="grow"></div>${missing?`<h2>החדר לא נמצא</h2><p class="soft">אולי הקישור חלקי, או שהמשחק כבר נסגר.</p><a class="main link" href="./index.html">פתיחת חדר חדש</a>`:`<h2>נכנסים לחדר…</h2>`}<div class="grow"></div></div>`,
name:()=>`<div class="wrap"><div class="grow"></div><h2>איך קוראים לך?</h2><form id="nf" style="display:grid;gap:14px"><input class="field" name="n" maxlength="18" required autocomplete="nickname" aria-label="השם שלך" value="${esc(load("bm-name",""))}"><button class="main">כניסה לחדר</button></form><div class="grow"></div></div>`,
lobby:()=>{const short=G.teams.filter(t=>members(t).length<2);return `<div class="wrap"><section><h2>מזמינים חברים</h2><p class="soft" style="margin:8px 0 14px">שולחים את הקישור ונכנסים יחד לשיחת וידאו.</p>${shareBox()}<p class="code" style="margin-top:8px">${esc(link())}</p></section>
<section><h3>קבוצות</h3>${squads()}<div>${G.teams.length<4?`<button class="ghost" data-a="add">הוספת קבוצה</button>`:""}${G.teams.length>2?`<button class="ghost" data-a="del">הסרת קבוצה</button>`:""}</div></section>
<section><h3>אילו מילים?</h3><div class="packs">${Object.entries(PACKS).map(([k,p])=>`<button data-a="pack" data-v="${k}" aria-pressed="${G.packs.includes(k)}"><b>${p.name}</b><span>${p.note}</span></button>`).join("")}</div><button class="ghost" style="padding:0" data-a="resetwords">${wordsReset||"איפוס המילים שכבר הופיעו"}</button></section>
<section><h3>זמן לתור</h3>${seg("seconds",[[30,"30 שניות"],[60,"דקה"],[90,"דקה וחצי"]])}</section>
<section><h3>משחקים עד</h3>${seg("target",[[20,"20"],[30,"30"],[50,"50"]])}</section>
<section><h3>דילוג על מילה</h3>${seg("penalty",[[true,"מוריד נקודה"],[false,"בחינם"]])}</section>
<div>${short.length?`<p class="soft" style="margin-bottom:10px">צריך לפחות שני שחקנים בכל קבוצה.</p>`:""}<button class="main" data-a="begin" ${short.length?"disabled":""}>מתחילים</button></div></div>`},
pick:()=>`<div class="wrap"><h2>לאיזו קבוצה?</h2><section>${squads()}</section></div>`,
ready:()=>{const id=nextUp(),my=mine.team===team();return `<div class="wrap"><section>${board()}</section><div class="grow"></div><section><p class="soft">${G.turn&&G.turn%G.teams.length===0&&topScore()>=G.target?"תיקו בצמרת! סיבוב הכרעה. ":""}התור של ${NAMES[team()]}</p><h1 class="name">${id===me?"תורך להסביר":id?esc(nameOf(id)):NAMES[team()]}</h1><p>${id===me?"רק המסך הזה יראה את המילה. אסור להגיד אותה, חלק ממנה או תרגום שלה.":my?"מתכוננים לנחש בקול.":"מקשיבים. במילה האחרונה גם אתם יכולים לנחש."}</p></section><div class="grow"></div><div>${id===me?`<button class="main" data-a="start">התחלת התור</button>`:my?`<button class="alt" data-a="start">אני אסביר הפעם</button>`:!id?`<button class="alt" data-a="skipteam">הקבוצה לא מחוברת, מדלגים</button>`:""}<button class="ghost" data-a="copy">${notice||"העתקת קישור לחדר"}</button><button class="ghost" data-a="quit">חזרה ללובי</button></div></div>`},
play:()=>{const ex=G.explainer===me,g=G.log.filter(x=>x.ok),c=control();return `<div class="play"><div class="fill"></div><div class="stage"><div class="top"><div class="pill time" role="timer"></div>${c?`<button class="pill" data-a="pause">${G.paused?"המשך":"הפסקה"}</button>`:`<div class="pill">${g.length} ניחושים</div>`}</div>${ex?`<div class="card"><div class="word">${G.paused?"בהפסקה":esc(G.word)}</div></div><div class="acts"><button class="yes" data-a="yes" ${G.paused?"disabled":""}>ניחשו</button><button class="no" data-a="no" ${G.paused?"disabled":""}>דילוג</button></div>`:`<div class="card"><div class="watch"><span>${mine.team===team()?"מנחשים בקול!":"מקשיבים לקבוצה השנייה"}</span><big>${G.paused?"בהפסקה":"ההסבר של "+esc(nameOf(G.explainer))}</big><span>${G.log.length?`${G.log.at(-1).ok?"ניחשו":"דילגו"}: ${esc(G.log.at(-1).w)}`:"המילה הראשונה בדרך"}</span></div></div>`}</div></div>`},
last:()=>control()?`<div class="wrap"><section><p class="soft">נגמר הזמן. מסיימים להסביר, וכל הקבוצות מנחשות:</p><h1>${esc(G.word)}</h1></section><div class="grow"></div><section><h3>מי ניחש ראשון?</h3><div class="choices">${G.teams.map(t=>`<button style="--c:${COLORS[t]}" data-a="bonus" data-v="${t}">${NAMES[t]}</button>`).join("")}<button class="none" data-a="bonus" data-v="-1">אף אחד</button></div></section></div>`
 :`<div class="wrap"><div class="grow"></div><section><h1>מילה אחרונה</h1><p>כולם יכולים לנחש! ${esc(nameOf(G.explainer))} עוד באמצע ההסבר.</p></section><div class="grow"></div></div>`,
review:()=>{const c=control();return `<div class="wrap"><section><p class="soft">${NAMES[team()]} בתור הזה</p><h2 class="name">${pts(points())}</h2><p>המילה האחרונה: ${esc(G.word)}${G.bonus===null?"":`, נקודה ל${NAMES[G.bonus]}`}</p></section><section class="grow"><p class="soft">${!G.log.length?"לא נוחשו מילים בתור הזה.":c?"טעיתם? נגיעה במילה משנה את התוצאה.":""}</p><ul class="review">${G.log.map((x,i)=>`<li><button ${c?`data-a="flip" data-v="${i}"`:"disabled style='opacity:1'"} class="${x.ok?"":"off"}"><span>${esc(x.w)}</span><span>${x.ok?"ניחשו":"דילוג"}</span></button></li>`).join("")}</ul></section>${c?`<button class="main" data-a="finish">אישור הניקוד</button>`:`<p class="soft">מחכים לאישור של ${esc(nameOf(G.explainer))}</p>`}</div>`},
win:()=>{const w=G.teams.reduce((a,b)=>(G.scores[b]||0)>(G.scores[a]||0)?b:a);return `<div class="wrap" style="--team:${COLORS[w]}"><div class="grow"></div><section><p class="soft">והניצחון הולך אל</p><h1 class="name">${NAMES[w]}</h1></section><section>${board()}</section><div class="grow"></div><div><button class="main" data-a="begin">משחק נוסף</button><button class="ghost" data-a="quit">חזרה ללובי</button></div></div>`}
};
let shown="", wordsReset="";
function view(){
  if(!room)return "home"; if(!G)return "wait"; if(!mine)return "name";
  if(G.phase!=="lobby"&&!G.teams.includes(mine.team))return "pick";
  return G.phase;
}
function render(){
  document.getElementById("net").hidden=!room||(live&&client?.connected);
  const v=view(); document.documentElement.style.setProperty("--team",["ready","play","last","review"].includes(v)?COLORS[team()]:COLORS[0]);
  const html=VIEWS[v](); if(html===shown)return;
  const same=app.dataset.v===v, a=document.activeElement?.dataset, q=same&&a?.a?`[data-a="${a.a}"]`+(a.k?`[data-k="${a.k}"]`:"")+(a.v!==undefined?`[data-v="${a.v}"]`:""):null;
  shown=html; app.innerHTML=html; app.dataset.v=v; if(!same)scrollTo(0,0); if(q)$(q)?.focus({preventScroll:true});
  if(v==="play"){paintTime();refit()}
}
function paintTime(){const l=left();$(".fill").style.transform=`scaleY(${Math.min(1,l/(G.seconds*1000))})`;$(".time").textContent=Math.ceil(l/1000);$(".play").classList.toggle("late",!G.paused&&l<=10000)}
function refit(){const el=$(".word");if(!el)return;const b=el.parentElement,W=b.clientWidth-40,H=b.clientHeight-40;for(let n=Math.min(190,H*.8);n>30;n-=4){el.style.fontSize=n+"px";if(el.scrollWidth<=W&&el.scrollHeight<=H)break}}
addEventListener("resize",refit);document.fonts?.ready.then(refit);document.fonts?.addEventListener?.("loadingdone",refit);

const ACT={
 create(){room=rnd(12);history.replaceState(null,"","#"+room);G={rev:1,by:me,phase:"lobby",teams:[0,1],seconds:60,target:30,penalty:true,packs:["easy","hard","israel"],left:0,paused:false,used:load("bm-used",[]).map(w=>IDX.get(w)).filter(i=>i!==undefined)};newGame(G);remember();render();connect()},
 async copy(){try{await navigator.clipboard.writeText(link());notice="הקישור הועתק"}catch{prompt("הקישור לחדר:",link());return} render();setTimeout(()=>{notice="";render()},2000)},
 resetwords(){if(!confirm("לאפס? מילים שכבר הופיעו יוכלו להופיע שוב."))return;if(G){if(!live||!client?.connected)return;store("bm-used",[]);change(g=>{g.used=[];g.resets=(g.resets||0)+1})}else store("bm-used",[]);wordsReset="המילים אופסו";render();setTimeout(()=>{wordsReset="";render()},2500)},
 team(v){mine.team=+v;store("bm-mine-"+room,mine);announce();render()},
 add(){change(g=>{g.teams.push([0,1,2,3].find(t=>!g.teams.includes(t)))})},
 del(){change(g=>{g.teams.pop()})},
 pack(v){change(g=>{const on=g.packs.includes(v);if(on&&g.packs.length===1)return;g.packs=on?g.packs.filter(x=>x!==v):[...g.packs,v]})},
 set(v,k){change(g=>{g[k]=k==="penalty"?v==="true":+v})},
 begin(){change(g=>{newGame(g);g.phase="ready"})},
 start(){lockUntil=Date.now()+400;beat=Date.now();beep(660,.2);change(g=>{g.phase="play";g.explainer=me;g.log=[];g.bonus=null;g.paused=false;g.left=g.seconds*1000;draw(g)})},
 pause(){change(g=>{g.paused=!g.paused})},
 yes(){answer(true)}, no(){answer(false)},
 bonus(v){if(Date.now()<lockUntil)return;change(g=>{g.bonus=+v<0?null:+v;g.phase="review"})},
 flip(v){change(g=>{g.log[v].ok=!g.log[v].ok})},
 finish(){change(g=>{const t=team();g.scores[t]=Math.max(0,(g.scores[t]||0)+points());if(g.bonus!==null)g.scores[g.bonus]=(g.scores[g.bonus]||0)+1;
   g.turn++;g.log=[];g.bonus=null;g.word=null;g.explainer=null;
   const top=topScore();g.phase=g.turn%g.teams.length===0&&top>=g.target&&g.teams.filter(x=>(g.scores[x]||0)===top).length===1?"win":"ready"})},
 skipteam(){change(g=>{g.turn++})},
 quit(){if(G.phase==="win"||confirm("לחזור ללובי? המשחק ייגמר לכולם."))change(g=>{newGame(g);g.phase="lobby"})}
};
app.addEventListener("click",e=>{const b=e.target.closest("[data-a]");if(b&&!b.disabled)ACT[b.dataset.a](b.dataset.v,b.dataset.k)});
app.addEventListener("submit",e=>{e.preventDefault();const name=new FormData(e.target).get("n").trim();if(!name)return;store("bm-name",name);
  const n=G.teams.map(t=>members(t).length);
  mine={name,team:G.teams[n.indexOf(Math.min(...n))],joined:Date.now(),on:true};store("bm-mine-"+room,mine);announce();shareSeen();render()});
addEventListener("keydown",e=>{if(!G||view()!=="play"||e.repeat)return;
  if(e.code==="Space"||e.code==="ArrowRight"){e.preventDefault();answer(true)}else if(e.code==="ArrowLeft"){e.preventDefault();answer(false)}});
// מונעים כיבוי מסך בזמן משחק
const awake=()=>{if(room&&!document.hidden)navigator.wakeLock?.request("screen").catch(()=>{})};
document.addEventListener("visibilitychange",awake);
addEventListener("hashchange",()=>location.reload());
if(room){ mine=load("bm-mine-"+room,null); if(mine)P[me]=mine; G=load("bm-room-"+room,null); if(G){if(G.phase==="play"&&!G.paused)G.left=Math.max(0,G.left-(Date.now()-G.savedAt));deadline=Date.now()+G.left} connect(); awake(); }
render();
