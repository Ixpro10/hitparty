/* Partidas online por turnos: cada jugador en su teléfono, todos ven la línea de tiempo de quien juega.
   Turno: suena el fragmento → el jugador ubica la carta → 10 s para que otros usen una ficha → se revela.
   La página es estática, así que los mensajes pasan por servidores MQTT públicos y gratuitos (tres a la vez,
   por si alguno falla), cifrados con una clave que sale del código de la sala. El teléfono de quien crea la
   sala lleva la partida: elige canciones, corrige respuestas y manda el estado a los demás. */
{
const BROKERS=['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt','wss://test.mosquitto.org:8081/mqtt'];
const ABC='ABCDEFGHJKMNPQRSTUVWXYZ23456789',CODE=5,MAX=12,GONE=20000,STEAL=10000,TOK0=0,TOKMAX=5;
const rnd=(n,abc=ABC)=>[...crypto.getRandomValues(new Uint8Array(n))].map(x=>abc[x%abc.length]).join('');
const cleanCode=t=>String(t||'').toUpperCase().replace(/[^A-Z0-9]/g,'').slice(0,CODE);
const cleanName=t=>String(t||'').replace(/\s+/g,' ').trim().slice(0,16);

/* ---------- connection ---------- */
let libP=null;
const loadLib=()=>libP||(libP=new Promise((ok,ko)=>{const t=document.createElement('script');t.src='lib/mqtt.min.js';t.onload=ok;t.onerror=()=>{libP=null;t.remove();ko(new Error('lib'))};document.head.append(t)}));
class Net{
 constructor(code,me,onMsg,onLink){Object.assign(this,{code,me,onMsg,onLink,clients:[],seen:new Set(),dead:false})}
 async start(){
  const te=new TextEncoder(),raw=te.encode('hitparty:'+this.code);
  const h=new Uint8Array(await crypto.subtle.digest('SHA-256',raw));
  this.topic='hitparty/v1/'+[...h.slice(0,12)].map(x=>x.toString(16).padStart(2,'0')).join('');
  const k=await crypto.subtle.importKey('raw',raw,'PBKDF2',false,['deriveKey']);
  this.key=await crypto.subtle.deriveKey({name:'PBKDF2',salt:te.encode('hitparty-sala'),iterations:100000,hash:'SHA-256'},k,{name:'AES-GCM',length:256},false,['encrypt','decrypt']);
  await loadLib();this.connect();
 }
 connect(){
  if(this.dead)return;
  this.clients.forEach(c=>c.end(true));
  this.clients=BROKERS.map(u=>{
   const c=mqtt.connect(u,{clientId:'hp_'+rnd(16),clean:true,keepalive:20,reconnectPeriod:2500,connectTimeout:8000,queueQoSZero:false});
   c.on('connect',()=>c.subscribe(this.topic,e=>{if(!e&&this.clients.includes(c)){c.ready=true;this.onLink(true)}}));
   c.on('close',()=>{c.ready=false;if(this.clients.includes(c))this.onLink(this.up())});
   c.on('error',()=>{});
   c.on('message',(t,p)=>this.recv(p));
   return c});
 }
 up(){return this.clients.some(c=>c.ready)}
 async send(m){
  if(!this.key)return;
  const iv=crypto.getRandomValues(new Uint8Array(12));
  const body=new Uint8Array(await crypto.subtle.encrypt({name:'AES-GCM',iv},this.key,new TextEncoder().encode(JSON.stringify({...m,f:this.me,n:rnd(12)}))));
  const out=new Uint8Array(12+body.length);out.set(iv);out.set(body,12);
  for(const c of this.clients)if(c.ready)c.publish(this.topic,out,{qos:0});
 }
 async recv(p){
  let m;try{const u=new Uint8Array(p);m=JSON.parse(new TextDecoder().decode(await crypto.subtle.decrypt({name:'AES-GCM',iv:u.slice(0,12)},this.key,u.slice(12))))}catch(e){return}
  if(this.dead||!m||m.f===this.me||typeof m.f!=='string'||this.seen.has(m.n))return;
  this.seen.add(m.n);if(this.seen.size>600)this.seen=new Set([...this.seen].slice(-300));
  if(m.to&&m.to!==this.me)return;
  this.onMsg(m);
 }
 stop(){this.dead=true;this.clients.forEach(c=>c.end(true));this.clients=[]}
}

/* ---------- rules ---------- */
const fits=(tl,i,y)=>Number.isInteger(i)&&i>=0&&i<=tl.length&&(i===0||tl[i-1].y<=y)&&(i===tl.length||tl[i].y>=y);
const card=s=>({y:+s.year,t:s.title,a:s.artist});
const insert=(tl,c)=>{let i=tl.findIndex(x=>x.y>c.y);if(i<0)i=tl.length;tl.splice(i,0,c)};
/* Title and artist typed by the player. Compared by how they sound in Spanish or English, so k/c/q, s/c/z, b/v,
   y/ll/i, a silent h, doubled letters and accents don't count as mistakes, plus one typo for every four letters. */
const plain=x=>String(x||'').normalize('NFKD').replace(/[\u0300-\u036f]/g,'').toLowerCase().replace(/\(.*?\)|\[.*?\]/g,'').replace(/&|\b(and|y|the|el|la|los|las)\b/g,' ').replace(/[^\p{L}\p{N}]/gu,'');
const spoken=x=>plain(x).replace(/ph/g,'f').replace(/[cs]h/g,'x').replace(/h/g,'').replace(/qu(?=[ei])/g,'k').replace(/gu(?=[ei])/g,'g').replace(/c(?=[eiy])/g,'s').replace(/[cq]/g,'k').replace(/z/g,'s').replace(/v/g,'b').replace(/w/g,'u').replace(/ll|y/g,'i').replace(/(.)\1+/g,'$1');
function dist(a,b){let d=[...Array(b.length+1).keys()];for(let i=1;i<=a.length;i++){const n=[i];for(let j=1;j<=b.length;j++)n[j]=Math.min(d[j]+1,n[j-1]+1,d[j-1]+(a[i-1]!==b[j-1]));d=n}return d[b.length]}
const bare=x=>String(x||'').toLowerCase().replace(/\s+/g,' ').trim();
const alike=(g,x)=>{if(!bare(g)||!bare(x))return false;if(bare(g)===bare(x))return true;const a=spoken(g),b=spoken(x);return!!a&&!!b&&dist(a,b)<=Math.floor(b.length/4)};
const pieces=x=>[x,...x.split(/ ft\.? | feat\.? | featuring |,| & | and | with | con | vs\.? | y | x |\/|;/i)];
/* Any one of the credited artists is enough; if several are typed, one of them has to be right. */
const named=(g,s)=>!!g&&[s.title,s.title.split(' - ')[0],...s.title.split('/')].some(t=>alike(g.t,t))&&pieces(s.artist).some(a=>pieces(g.a).some(b=>alike(b,a)));

window.HitpartyOnline=ctx=>{
const {$,esc,store,toast,songs,preview,art,silence,clipLen}=ctx,box=$('#sala');
const ses={get(){try{return JSON.parse(sessionStorage.getItem('aaa.room'))}catch(e){return null}},set(v){try{v?sessionStorage.setItem('aaa.room',JSON.stringify(v)):sessionStorage.removeItem('aaa.room')}catch(e){}}};
let net=null,R=null,S=null,sel=null,draft={t:'',a:''},skew=0,mineOpen=false,stealT=null,link=false,hostSeen=0,busy=false,played=0,visible=false,tab='new',wake=null,lastPv=0,closing=false,joinAt=0,ended='';
/* R: what this phone remembers {code,me,name,host:bool,hostId,state,song,used,set}; S: the shared game state */

const byP=id=>S?.players.find(p=>p.id===id),mePl=()=>byP(R.me),turnPl=()=>byP(S?.turn);
const left=()=>Math.max(0,S.until-Date.now()-skew);
const canSteal=p=>p.on&&p.id!==S.turn&&p.tok>0;
const hostName=()=>S?.players.find(p=>p.id===S.host)?.name||'quien creó la sala';
function save(){if(!R)return;R.at=Date.now();if(R.host)R.state=S;ses.set(R);store.set('room',R)}
function forget(){ses.set(null);if(store.get('room',null)?.me===R?.me)store.set('room',null)}
/* Same tab: always ours. Another tab may still be using the stored room, so wait until it goes quiet. */
function saved(){const s=ses.get();if(s?.code)return s;const l=store.get('room',null);return l?.code&&Date.now()-l.at>8000&&Date.now()-l.at<6*3600e3?l:null}

/* ---------- sound ---------- */
const snd=new Audio();snd.preload='auto';snd.playsInline=true;let sndT=null,sndJob=0,sndMsg='';
function unlock(){try{if(navigator.audioSession)navigator.audioSession.type='playback'}catch(e){}snd.src=silence;snd.play().catch(()=>{})}
function quiet(){sndJob++;clearTimeout(sndT);snd.pause()}
function say(t){sndMsg=t;const e=$('#oSnd');if(e)e.textContent=t}
async function sound(){
 if(!S?.pv||!/^https:\/\//.test(S.pv))return;
 quiet();const j=sndJob,len=S.len;say('Cargando la canción…');
 try{
  if(snd.src!==S.pv||snd.error){snd.src=S.pv;snd.load()}
  if(snd.readyState<1)await new Promise((ok,ko)=>{const t=setTimeout(()=>ko(new Error('timeout')),9000);snd.addEventListener('loadedmetadata',()=>{clearTimeout(t);ok()},{once:true});snd.addEventListener('error',()=>{clearTimeout(t);ko(new Error('load'))},{once:true})});
  if(j!==sndJob)return;
  const room=snd.duration-len-.5;snd.currentTime=room>0?room*S.frac:0;await snd.play();
  if(j!==sndJob){return}
  say('Sonando el fragmento');sndT=setTimeout(()=>{snd.pause();say('Terminó el fragmento.')},len*1000);
 }catch(e){
  if(j!==sndJob||e.name==='AbortError')return;
  if(e.name==='NotAllowedError'){say('Toca “Escuchar” para oír la canción.');return}
  say('No cargó la canción. Toca “Escuchar” para probar otra vez.');
  R.host?freshPv():net.send({t:'pv',r:S.round});
 }
}
const hear=()=>{if(S&&S.phase==='play'&&visible&&played!==S.round){played=S.round;sound()}};

/* ---------- host: runs the game ---------- */
const sendState=to=>net.send({t:'state',s:S,now:Date.now(),...(to?{to}:{})});
function push(){S.v=Math.max(S.v+1,Date.now());save();sendState();fresh();paint();hear()}
function hostPlayer(id,name){return{id,name,tl:[],tok:TOK0,on:true}}
const seen={};
async function resolvePv(s){try{const u=await preview(s);return/^https:\/\//.test(u||'')?u:null}catch(e){return null}}
async function freshPv(){if(!R?.host||!R.song||Date.now()-lastPv<10000)return;lastPv=Date.now();const r=S.round,u=await resolvePv(R.song);if(u&&S?.round===r){S.pv=u;push()}}
function deck(){
 const all=songs().filter(s=>s.title&&+s.year&&(R.set==='all'||(R.set==='new'?+s.year>=1980:s.kind===R.set)));
 let left=all.filter(s=>!R.used.includes(s.id));if(left.length<8){R.used=[];left=all}
 return left;
}
function draw(){const d=deck(),s=d[Math.random()*d.length|0];if(s)R.used.push(s.id);return s}
function deal(p){const s=draw();p.tl=s?[card(s)]:[];p.tok=TOK0}
/* Next player in the circle who is still here. */
function after(id){const L=S.players,i=L.findIndex(p=>p.id===id);for(let k=1;k<=L.length;k++){const p=L[(i+k)%L.length];if(p.on)return p.id}return S.host}
function begin(){
 if(busy)return;S.players=S.players.filter(p=>p.on);S.players.forEach(deal);
 Object.assign(S,{phase:'ready',winner:null,song:null,res:null,pv:'',bets:[],pass:[],place:null,turn:S.players[Math.random()*S.players.length|0].id});S.next=S.turn;push();
}
/* The player whose turn comes next taps "Escuchar": find a song that loads and play it for everyone. */
async function go(id){
 if(busy||S.phase!=='ready'&&S.phase!=='reveal'||id!==S.next)return;await song(id);
}
async function song(turn){
 busy=true;S.busy=true;push();
 let s=null,pv=null;
 for(let i=0;i<8&&!pv&&R;i++){s=draw();if(!s)break;pv=await resolvePv(s)}
 busy=false;if(!R||!S)return false;S.busy=false;
 if(!pv){toast('No pude cargar canciones. Revisa tu internet y prueba de nuevo.');push();return false}
 lastPv=Date.now();R.guess=null;R.song={id:s.id,title:s.title,artist:s.artist,year:s.year,dz:s.dz};
 Object.assign(S,{phase:'play',round:S.round+1,turn:byP(turn)?.on?turn:after(turn),pv,frac:Math.random(),song:null,res:null,place:null,bets:[],pass:[]});sel=null;push();return true;
}
function place(id,r,i,g){
 const p=turnPl();if(busy||S.phase!=='play'||r!==S.round||id!==S.turn||!Number.isInteger(i)||i<0||i>p.tl.length)return;
 S.place=i;R.guess=g&&typeof g==='object'?{t:String(g.t||'').slice(0,80),a:String(g.a||'').slice(0,80)}:null;
 if(!S.players.some(canSteal)){reveal();return}
 S.phase='steal';S.until=Date.now()+STEAL;push();armSteal();
}
/* A little slack so that a token used in the last second still arrives. */
function armSteal(){clearTimeout(stealT);const r=S.round;stealT=setTimeout(()=>{if(R?.host&&S?.phase==='steal'&&S.round===r)reveal()},Math.max(0,S.until-Date.now())+700)}
function bet(id,r,i){
 const p=byP(id);if(S.phase!=='steal'||r!==S.round||!p||!canSteal(p)||S.bets.some(b=>b.id===id||b.i===i)||!Number.isInteger(i)||i<0||i>turnPl().tl.length||i===S.place)return;
 p.tok--;S.bets.push({id,i});push();settled();
}
function pass(id,r){if(S.phase!=='steal'||r!==S.round||S.pass.includes(id))return;S.pass.push(id);push();settled()}
/* No need to run out the clock once everyone who has a token has decided. */
const settled=()=>{if(S.phase==='steal'&&S.players.every(p=>!canSteal(p)||S.pass.includes(p.id)||S.bets.some(b=>b.id===p.id)))reveal()};
function reveal(gone){
 clearTimeout(stealT);if(S.phase!=='play'&&S.phase!=='steal')return;
 const p=turnPl(),y=+R.song.year,c={...card(R.song),r:S.round},before=p.tl;
 const ok=!gone&&S.place!==null&&fits(before,S.place,y),hit=ok||gone?null:S.bets.find(b=>fits(before,b.i,y)&&byP(b.id)),knew=!gone&&named(R.guess,R.song);
 if(ok)p.tl.splice(S.place,0,c);else if(hit)insert(byP(hit.id).tl,c);
 if(knew)p.tok=Math.min(TOKMAX,p.tok+1);
 S.song={...R.song};S.res={ok,by:hit?.id||null,knew,gone:!!gone};S.phase='reveal';S.next=after(S.turn);win();
 quiet();push();
}
const win=()=>{const w=S.players.find(p=>p.tl.length>=S.goal);if(w){S.phase='end';S.winner=w.id}};
async function skip(id,r){
 const p=turnPl();if(busy||S.phase!=='play'||r!==S.round||id!==S.turn||p.tok<1)return;
 quiet();if(await song(id)){p.tok--;push()}
}
function buy(id,r){
 const p=turnPl();if(busy||S.phase!=='play'||r!==S.round||id!==S.turn||p.tok<3)return;
 const s=draw();if(!s)return;p.tok-=3;insert(p.tl,{...card(s),r:S.round});S.bought=S.round;win();
 if(S.phase==='end'){S.song={...s};S.res={bought:true};quiet()}push();
}
/* Someone left: don't leave the table waiting for them. */
function check(){
 if(S.phase==='lobby'||S.phase==='end')return;
 if(S.phase==='play'&&!busy&&!turnPl()?.on){reveal(true);return}
 if((S.phase==='ready'||S.phase==='reveal')&&!byP(S.next)?.on){const n=after(S.next);if(n!==S.next){S.next=n;if(S.phase==='ready')S.turn=n;push()}}
 settled();
}
function hostMsg(m){
 const p=S.players.find(x=>x.id===m.f);
 if(m.t==='hello'){
  const name=cleanName(m.name)||'Jugador';seen[m.f]=Date.now();
  if(p){const same=p.on&&p.name===name;p.on=true;p.name=name;if(!same){push();return}if(m.v!==S.v)sendState(m.f);return}
  if(S.players.length>=MAX){net.send({t:'full',to:m.f});return}
  const n=hostPlayer(m.f,name);if(S.phase!=='lobby')deal(n);S.players.push(n);push();return;
 }
 if(!p)return;seen[m.f]=Date.now();
 if(m.t==='go'&&m.r===S.round)go(m.f);
 if(m.t==='place')place(m.f,m.r,m.i,m.g);
 if(m.t==='bet')bet(m.f,m.r,m.i);
 if(m.t==='pass')pass(m.f,m.r);
 if(m.t==='skip')skip(m.f,m.r);
 if(m.t==='buy')buy(m.f,m.r);
 if(m.t==='pv'&&m.r===S.round)freshPv();
 if(m.t==='bye'){if(S.phase==='lobby')S.players=S.players.filter(x=>x!==p);else p.on=false;push();check()}
}

/* ---------- guests ---------- */
const hello=()=>net?.send({t:'hello',name:R.name,v:S?.v||0});
function guestMsg(m){
 if(R.hostId&&m.f!==R.hostId)return;
 if(m.t==='full'&&!S){quit('La sala está llena: caben '+MAX+' jugadores.');return}
 if(m.t==='closed'&&R.hostId){quit('La sala se cerró.');return}
 if(m.t==='beat'&&R.hostId){const was=lost();hostSeen=Date.now();if(m.v!==S?.v)hello();if(was)paint();return}
 if(m.t!=='state'||!m.s||m.s.host!==m.f||!Array.isArray(m.s.players)||(S&&m.s.v<=S.v&&hostSeen))return;
 if(!m.s.players.some(p=>p.id===R.me)){hostSeen=Date.now();hello();return}
 const first=!R.hostId;R.hostId=m.f;hostSeen=Date.now();
 if(S&&(m.s.round!==S.round||m.s.phase!==S.phase))sel=null;
 const wasOn=S?.phase==='play'||S?.phase==='steal';S=m.s;skew=(+m.now||Date.now())-Date.now();if(wasOn&&S.phase!=='play'&&S.phase!=='steal')quiet();
 if(first)save();fresh();paint();hear();
}
/* New song: clear what was typed. Line changed (a card was bought): the chosen gap no longer means the same. */
let draftR=0,lineN='';
function fresh(){if(draftR!==S.round){draftR=S.round;draft={t:'',a:''};sndMsg=''}const k=S.turn+turnPl()?.tl.length;if(k!==lineN){lineN=k;sel=null}}
const lost=()=>!R.host&&S&&Date.now()-hostSeen>15000;

/* ---------- heartbeat ---------- */
let last=0,tick=0;
setInterval(()=>{
 if(!net||!R)return;const now=Date.now(),gap=now-last;last=now;tick++;
 if(tick%2===0)save();
 if(R.host){
  /* After the phone slept nobody has been heard for a while: give everyone time before marking them away. */
  if(gap>6000)S.players.forEach(p=>seen[p.id]=now);
  let ch=false;for(const p of S.players)if(p.id!==R.me&&p.on&&now-(seen[p.id]||(seen[p.id]=now))>GONE){p.on=false;ch=true}
  if(S.phase==='steal'&&now>S.until+2500)reveal();
  if(ch){if(S.phase==='lobby')S.players=S.players.filter(p=>p.on);push();check()}
  else if(tick%2===0)net.send({t:'beat',v:S.v});
 }else{if(!S||tick%3===0)hello();if(!S||lost())paintWait()}
},2000);
document.addEventListener('visibilitychange',()=>{if(document.visibilityState!=='visible'||!net)return;stayAwake();if(Date.now()-last>5000||!net.up()){net.connect();if(!R.host)hostSeen=Date.now()}});
async function stayAwake(){if(!net||!visible)return;try{wake=await navigator.wakeLock?.request('screen')}catch(e){}}

/* ---------- enter and leave ---------- */
async function enter(r){
 net?.stop();R=r;ended='';played=0;sel=null;link=false;closing=false;hostSeen=0;last=joinAt=Date.now();S=r.host?r.state:null;
 store.set('nick',r.name);unlock();save();
 if(R.host){skew=0;busy=S.busy=false;S.players.forEach(p=>seen[p.id]=Date.now());if(S.phase==='steal'){S.until=Date.now()+STEAL;armSteal()}const p=mePl();if(p){p.name=r.name;p.on=true}}
 const n=net=new Net(r.code,r.me,m=>{if(net===n)R.host?hostMsg(m):guestMsg(m)},up=>{if(net!==n)return;const was=link;link=up;if(up){R.host?sendState():hello()}if(was!==up)paint()});
 if(location.hash!=='#sala='+r.code)history.replaceState(null,'','#sala='+r.code);
 paint();hear();stayAwake();
 try{await n.start()}catch(e){if(net===n)quit(e.message==='lib'?'No pude cargar la conexión. Revisa tu internet.':'Este navegador no permite partidas online.')}
}
function create(name,set){
 const me=rnd(12),code=rnd(CODE);
 return enter({code,me,name,host:true,hostId:me,set,used:[],song:null,state:{v:0,host:me,phase:'lobby',round:0,goal:10,len:clipLen(),pv:'',frac:0,song:null,res:null,winner:null,turn:null,next:null,place:null,bets:[],pass:[],until:0,players:[hostPlayer(me,name)]}});
}
function join(name,code){const o=saved();return enter(o&&o.code===code?{...o,name}:{code,me:rnd(12),name,host:false,hostId:null})}
function quit(msg){
 quiet();clearTimeout(stealT);const n=net;net=null;forget();setTimeout(()=>n?.stop(),600);wake?.release?.().catch(()=>{});wake=null;
 R=S=null;ended=msg||'';tab=msg?'join':'new';if(location.hash.startsWith('#sala'))history.replaceState(null,'','#sala');paint();
}
function leave(){
 if(R.host&&!closing&&S.players.length>1){closing=true;paint();setTimeout(()=>{if(closing){closing=false;paint()}},4000);return}
 net.send({t:R.host?'closed':'bye'});quit('');
}
const roomUrl=()=>location.origin+location.pathname+'#sala='+R.code;
async function share(){
 const d={title:'Hitparty',text:'Juguemos Hitparty. Código de la sala: '+R.code,url:roomUrl()};
 if(navigator.share){try{await navigator.share(d);return}catch(e){if(e.name==='AbortError')return}}
 try{await navigator.clipboard.writeText(d.text+'\n'+d.url);toast('Enlace copiado')}catch(e){toast(d.url)}
}

/* ---------- screens ---------- */
const btn=(id,t,cls='',dis)=>'<button id="'+id+'" class="'+cls+'"'+(dis?' disabled':'')+'>'+t+'</button>';
function formView(){
 const code=cleanCode(location.hash.split('=')[1]),old=saved(),back=old&&(!code||old.code===code)?old:null;
 if(code)tab='join';
 const name=esc(store.get('nick',''));
 box.innerHTML='<div class="sec"><h2 class="oh">Jugar online</h2><p class="note">Cada persona juega desde su teléfono, en la misma pieza o a distancia. Por turnos: suena un fragmento, el jugador ubica la carta en su línea de tiempo y los demás pueden usar una ficha para quitársela.</p>'+
  (ended?'<p class="omsg" role="status">'+esc(ended)+'</p>':'')+
  (back?'<div class="panel" style="margin-bottom:16px"><b>Tienes una partida abierta: sala '+esc(back.code)+'</b>'+btn('oBack','Volver a la sala','sun')+'</div>':'')+
  '<div class="otabs" role="group" aria-label="Crear o entrar"><button data-tab="new" aria-pressed="'+(tab==='new')+'">Crear sala</button><button data-tab="join" aria-pressed="'+(tab==='join')+'">Entrar con código</button></div>'+
  '<form id="oForm" class="panel"><label>Tu nombre<input id="oName" maxlength="16" required autocomplete="nickname" value="'+name+'"></label>'+
  (tab==='new'?'<label>Canciones<select id="oSet"><option value="new">Desde 1980</option><option value="bb">Billboard 2010–2025</option><option value="latam">Chile y Sudamérica 1970–2000</option><option value="all">Todas, desde 1900</option></select></label><button class="main big">Crear sala</button>'
  :'<label>Código de la sala<input id="oCode" class="ocodein" maxlength="'+CODE+'" required autocomplete="off" autocapitalize="characters" spellcheck="false" value="'+esc(code)+'"></label><button class="main big">Entrar</button>')+'</form></div>';
 box.querySelectorAll('[data-tab]').forEach(b=>b.onclick=()=>{store.set('nick',cleanName($('#oName').value));ended='';tab=b.dataset.tab;if(tab==='new'&&code)history.replaceState(null,'','#sala');formView()});
 if(back)$('#oBack').onclick=()=>enter({...back,name:cleanName($('#oName').value)||back.name});
 $('#oForm').onsubmit=e=>{e.preventDefault();const n=cleanName($('#oName').value);if(!n){toast('Escribe tu nombre');return}
  if(tab==='new'){if(!songs().length){toast('Las canciones aún se están cargando');return}create(n,$('#oSet').value);return}
  const c=cleanCode($('#oCode').value);if(c.length!==CODE){toast('El código tiene '+CODE+' letras o números');return}join(n,c)};
}
function waitText(){
 if(!link)return Date.now()-joinAt>12000?'No logro conectarme. Revisa tu internet; sigo intentando.':'Conectando…';
 if(!S)return Date.now()-joinAt>12000?'Todavía no encuentro la sala. Revisa el código y que quien la creó tenga la página abierta.':'Buscando la sala…';
 if(lost())return'Se perdió la conexión con '+hostName()+'. La partida sigue cuando vuelva a abrir la página.';
 return'';
}
function paintLeft(){const e=$('#oLeft');if(e&&S)e.textContent=Math.ceil(left()/1000)}
setInterval(()=>{if(visible&&S?.phase==='steal')paintLeft()},200);
function paintWait(){const e=$('#oWait');if(!e)return;const t=waitText();if(e.textContent!==t)e.textContent=t;e.hidden=!t}
const toks=n=>Number(n)+(Number(n)===1?' ficha':' fichas');
function people(){
 const cur=S.phase==='ready'||S.phase==='reveal'?S.next:S.turn;
 return'<ul class="opeople">'+S.players.map(p=>{
  const b=S.bets.some(b=>b.id===p.id),st=!p.on?'desconectado':S.phase==='lobby'?(p.id===S.host?'creó la sala':''):S.phase==='end'?(p.id===S.winner?'ganó':''):S.phase==='steal'?(b?'usó una ficha':S.pass.includes(p.id)?'pasó':''):p.id===cur?(S.phase==='play'?'su turno':'sigue'):'';
  return'<li class="'+(p.on?'':'off')+(p.id===cur&&!['lobby','end'].includes(S.phase)?' cur':'')+'"><b>'+esc(p.name)+(p.id===R.me?' (tú)':'')+'</b><span>'+st+'</span>'+(S.phase==='lobby'?'':'<span class="otok">'+toks(p.tok)+'</span><em>'+Number(p.tl.length)+'/'+Number(S.goal)+'</em>')+'</li>'}).join('')+'</ul>';
}
const gapText=(tl,i)=>{const a=tl[i-1],b=tl[i];return!a?'Antes de '+Number(b?.y):!b?'Después de '+Number(a.y):a.y===b.y?'En '+Number(a.y):'Entre '+Number(a.y)+' y '+Number(b.y)};
/* pick: the gaps are buttons. While tokens are in play, taken gaps show who is there. */
function line(p,pick){
 const taken=i=>S.phase!=='steal'||p.id!==S.turn?'':i===S.place?esc(p.name)+' la puso aquí':S.bets.filter(b=>b.i===i).map(b=>'Ficha de '+esc(byP(b.id)?.name||'')).join('');
 const slot=i=>{const k=taken(i);return k?'<div class="otaken'+(i===S.place?'':' bet')+'">'+k+'</div>':pick?'<button class="oslot" data-i="'+i+'" aria-pressed="'+(sel===i)+'">'+gapText(p.tl,i)+'</button>':''};
 let h=slot(0);
 p.tl.forEach((c,i)=>{h+='<div class="ocard'+(c.r===S.round&&S.phase!=='ready'?' new':'')+'"><b>'+Number(c.y)+'</b><span>'+esc(c.t)+'<small>'+esc(c.a)+'</small></span></div>'+slot(i+1)});
 return'<div class="oline">'+h+'</div>';
}
/* Resend until the state shows it arrived: a message can be lost while reconnecting. */
function ask(m,done,run){
 if(R.host){run();return}
 const r=S.round,ph=S.phase,again=n=>{if(!net||!S||S.round!==r||S.phase!==ph||done())return;if(n>12){paint();toast('No se pudo enviar. Prueba otra vez.');return}net.send({...m,r});setTimeout(()=>again(n+1),1500)};again(0);
}
const lineTitle=p=>'<h3 class="oh3">'+(p.id===R.me?'Tu línea de tiempo':'Línea de tiempo de '+esc(p.name))+'</h3>';
const sending=id=>{const b=$('#'+id);if(b){b.disabled=true;b.textContent='Enviando…'}};
function paint(){
 $('#bOnline').textContent=R?'Volver a la sala '+R.code:'Jugar online';
 if(!visible)return;
 if(!R){formView();return}
 const w='<p class="omsg" id="oWait" role="status" hidden></p>',out=btn('oLeave',R.host?(closing?'¿Cerrar para todos? Toca otra vez':'Cerrar la sala'):'Salir de la sala','oquiet');
 let h='';const me=mePl(),tp=turnPl(),my=S&&S.turn===R.me,nx=byP(S?.next);
 const hearRow='<div class="row"><button id="oHear" class="sun">Escuchar otra vez</button><span class="note" id="oSnd" role="status">'+esc(sndMsg)+'</span></div>';
 const mineBox=()=>me&&!my?'<details id="oMine"'+(mineOpen?' open':'')+'><summary>Tu línea de tiempo ('+me.tl.length+')</summary>'+line(me,false)+'</details>':'';
 const goBtn=()=>S.busy?'<p class="omsg">Buscando la canción…</p>':S.next===R.me?btn('oGo','Escuchar mi canción','main big'):'<p class="note">Le toca a '+esc(nx?.name)+'. La canción sonará en todos los teléfonos cuando toque su botón.</p>';
 const jump=()=>R.host&&!S.busy&&(S.phase==='play'?!my:S.next!==R.me)?btn('oJump','Saltar el turno de '+esc(S.phase==='play'?tp.name:nx?.name),'oquiet'):'';
 if(!S)h='<h2 class="oh">Sala '+esc(R.code)+'</h2>'+w+out;
 else if(S.phase==='lobby'){
  h='<h2 class="oh">Sala abierta</h2>'+w+'<div class="panel oinvite"><span class="note">Código de la sala</span><div class="ocode">'+esc(R.code)+'</div><div id="oQr" role="img" aria-label="Código QR para entrar a la sala"></div>'+btn('oShare','Enviar invitación',R.host&&S.players.length>1?'':'sun')+'</div>'+
   '<h3 class="oh3">Jugadores ('+S.players.length+')</h3>'+people()+
   (R.host?btn('oStart','Empezar partida','main big',S.players.length<2)+'<p class="note">'+(S.players.length<2?'Podrás empezar cuando entre alguien más. ':'')+'Todos parten con una carta y sin fichas. Gana quien junte primero '+Number(S.goal)+' cartas. Deja esta página abierta: tu teléfono lleva la partida.</p>':'<p class="note">La partida parte cuando '+esc(hostName())+' la empiece.</p>')+out;
 }else if(S.phase==='ready'){
  h=w+'<h2 class="oh">'+(S.next===R.me?'Te toca empezar':'Empieza '+esc(nx?.name))+'</h2>'+goBtn()+people()+mineBox()+jump()+out;
 }else if(S.phase==='play'){
  h=w+'<h2 class="oh">'+(my?'¿Dónde va esta canción?':'Turno de '+esc(tp.name))+'</h2>'+(S.busy?'<p class="omsg">Buscando otra canción…</p>':hearRow)+
   (my?line(me,true)+
    '<fieldset class="panel oname"><legend>¿Sabes cuál es? Gana una ficha</legend><label>Título<input id="oGT" maxlength="80" autocomplete="off" value="'+esc(draft.t)+'"></label><label>Artista (basta uno)<input id="oGA" maxlength="80" autocomplete="off" value="'+esc(draft.a)+'"></label></fieldset>'+
    '<div class="obar">'+btn('oOk',sel===null?'Elige un lugar':'Confirmar','main big',sel===null||S.busy)+'</div>'+
    '<div class="row">'+btn('oSkip','Cambiar canción (1 ficha)','',me.tok<1||S.busy)+btn('oBuy','Comprar una carta (3 fichas)','',me.tok<3||S.busy)+'</div>'
   :'<p class="note">Está eligiendo dónde va la carta.</p>'+lineTitle(tp)+line(tp,false))+people()+mineBox()+jump()+out;
 }else if(S.phase==='steal'){
  const mb=S.bets.find(b=>b.id===R.me),can=!my&&me&&canSteal(me)&&!mb&&!S.pass.includes(R.me);
  h=w+'<div class="otimer"><h2 class="oh">'+(my?'¿Alguien usa una ficha?':can?'¿Usas una ficha?':mb?'Ficha puesta':'Tiempo de fichas')+'</h2><b id="oLeft" role="timer"></b></div>'+
   '<p class="note">'+(can?'Si crees que '+esc(tp.name)+' se equivocó, toca el lugar correcto. Si aciertas, la carta es tuya.':my?'Los demás pueden quitarte la carta si te equivocaste.':mb?'Ya elegiste tu lugar.':me&&me.tok<1&&!mb?'No tienes fichas.':'Esperando a los demás.')+'</p>'+
   lineTitle(tp)+line(tp,can)+(can?'<div class="obar ouse">'+btn('oBet',sel===null?'Elige un lugar':'Usar ficha','sun',sel===null)+btn('oPass','Pasar')+'</div>':'')+people()+out;
 }else{
  const s=S.song,q=S.res||{},end=S.phase==='end',by=byP(q.by),n=esc(tp?.name);
  const title=end?(S.winner===R.me?'¡Ganaste!':'Ganó '+esc(byP(S.winner)?.name)):q.gone?(tp?.on?'Turno saltado':'Se desconectó '+n):q.ok?(my?'¡Bien! La carta es tuya':'Acertó '+n):by?(by.id===R.me?'¡La carta es tuya!':'La gana '+esc(by.name)):my?'No iba ahí':'Falló '+n;
  const detail=[q.gone||q.bought?'':q.ok?'Se agrega a '+(my?'tu':'su')+' línea de tiempo.':by?(my?'Te equivocaste':n+' se equivocó')+' y '+(by.id===R.me?'tu ficha':'la ficha de '+esc(by.name))+' estaba en el lugar correcto.':'La carta se descarta.',q.knew?(my?'Ganas':n+' gana')+' una ficha por saber título y artista.':'',q.bought?'Compró su última carta con 3 fichas.':''].filter(Boolean).join(' ');
  const show=by||(end?byP(S.winner):tp);
  h=w+'<h2 class="oh">'+title+'</h2><div class="reveal"><div id="oArt"></div><div class="yr">'+esc(s.year)+'</div><div class="tt">'+esc(s.title)+'</div><div>'+esc(s.artist)+'</div></div>'+(detail?'<p>'+detail+'</p>':'')+
   (end?(R.host?btn('oAgain','Jugar otra vez','main big'):'<p class="note">'+esc(hostName())+' puede empezar otra partida.</p>'):goBtn())+
   people()+(show?lineTitle(show)+line(show,false):'')+(show?.id!==R.me&&me?'<h3 class="oh3">Tu línea de tiempo</h3>'+line(me,false):'')+(end?'':jump())+out;
 }
 const foc=document.activeElement?.id,car=document.activeElement?.selectionStart;
 const y=scrollY,hold=box.dataset.k===S?.phase+':'+S?.round;box.dataset.k=S?.phase+':'+S?.round;
 box.innerHTML='<div class="sec oroom">'+h+'</div>';scrollTo(0,hold?y:0);paintWait();paintLeft();
 if(foc&&/^oG/.test(foc)&&$('#'+foc)){$('#'+foc).focus({preventScroll:true});try{$('#'+foc).setSelectionRange(car,car)}catch(e){}}
 const on=(id,f)=>{const e=$('#'+id);if(e)e.onclick=f};
 const r=S?.round;
 on('oLeave',leave);on('oShare',share);on('oStart',begin);on('oAgain',begin);on('oHear',sound);
 on('oGo',()=>{sending('oGo');ask({t:'go'},()=>S.busy,()=>go(R.me))});
 on('oOk',()=>{if(sel===null)return;const i=sel,g={...draft};sending('oOk');ask({t:'place',i,g},()=>false,()=>place(R.me,r,i,g))});
 on('oSkip',()=>{sending('oSkip');ask({t:'skip'},()=>S.busy,()=>skip(R.me,r))});
 on('oBuy',()=>{const k=me.tl.length;sending('oBuy');ask({t:'buy'},()=>mePl()?.tl.length>k,()=>buy(R.me,r))});
 on('oBet',()=>{if(sel===null)return;const i=sel;sending('oBet');ask({t:'bet',i},()=>S.bets.some(b=>b.id===R.me||b.i===i),()=>bet(R.me,r,i))});
 on('oPass',()=>{sending('oPass');ask({t:'pass'},()=>S.pass.includes(R.me),()=>pass(R.me,r))});
 on('oJump',()=>{if(S.phase==='play')reveal(true);else{S.next=after(S.next);push()}});
 for(const[id,k]of[['oGT','t'],['oGA','a']]){const e=$('#'+id);if(e)e.oninput=()=>draft[k]=e.value}
 const mb=$('#oMine');if(mb)mb.ontoggle=()=>mineOpen=mb.open;
 box.querySelectorAll('.oslot').forEach(b=>b.onclick=()=>{sel=+b.dataset.i;box.querySelectorAll('.oslot').forEach(x=>x.setAttribute('aria-pressed',String(x===b)));const o=$('#oOk')||$('#oBet');o.disabled=!!S.busy;o.textContent=o.id==='oOk'?'Confirmar':'Usar ficha'});
 if($('#oQr')){const q=qrcode(0,'M');q.addData(roomUrl());q.make();$('#oQr').innerHTML=q.createSvgTag({cellSize:4,margin:8,scalable:true})}
 if($('#oArt')&&S.song){const r=S.round;art(S.song).then(u=>{const a=$('#oArt');if(u&&a&&S?.round===r){a.style.backgroundImage='url("'+u+'")';a.className='on'}})}
}
paint();
return{
 view(v){const was=visible;visible=v;if(v){
   const c=cleanCode(location.hash.split('=')[1]);
   if(R&&c&&c!==R.code){toast('Ya estás en la sala '+R.code+'. Sal de ella para entrar a otra.')}
   if(R)history.replaceState(null,'','#sala='+R.code);
   paint();hear();stayAwake()}
  else if(was){quiet();wake?.release?.().catch(()=>{});wake=null}}
};
};
}
