/* Partidas online: cada jugador en su teléfono, todos con la misma canción a la vez.
   La página es estática, así que los mensajes pasan por servidores MQTT públicos y gratuitos (tres a la vez,
   por si alguno falla), cifrados con una clave que sale del código de la sala. El teléfono de quien crea la
   sala lleva la partida: elige canciones, corrige respuestas y manda el estado a los demás. */
{
const BROKERS=['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt','wss://test.mosquitto.org:8081/mqtt'];
const ABC='ABCDEFGHJKMNPQRSTUVWXYZ23456789',CODE=5,MAX=12,GONE=20000;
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

window.HitpartyOnline=ctx=>{
const {$,esc,store,toast,songs,preview,art,silence,clipLen}=ctx,box=$('#sala');
const ses={get(){try{return JSON.parse(sessionStorage.getItem('aaa.room'))}catch(e){return null}},set(v){try{v?sessionStorage.setItem('aaa.room',JSON.stringify(v)):sessionStorage.removeItem('aaa.room')}catch(e){}}};
let net=null,R=null,S=null,sel=null,link=false,hostSeen=0,busy=false,played=0,visible=false,tab='new',wake=null,lastPv=0,closing=false,joinAt=0,ended='';
/* R: what this phone remembers {code,me,name,host:bool,hostId,state,song,used,set}; S: the shared game state */

const mePl=()=>S?.players.find(p=>p.id===R.me);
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
  say('Sonando');sndT=setTimeout(()=>{snd.pause();say('Terminó el fragmento.')},len*1000);
 }catch(e){
  if(j!==sndJob||e.name==='AbortError')return;
  if(e.name==='NotAllowedError'){say('Toca “Escuchar” para oír la canción.');return}
  say('No cargó la canción. Toca “Escuchar” para probar otra vez.');
  R.host?freshPv():net.send({t:'pv',r:S.round});
 }
}
const hear=()=>{if(S&&S.phase==='play'&&visible&&played!==S.round){played=S.round;sound()}};

/* ---------- host: runs the game ---------- */
function push(){S.v=Math.max(S.v+1,Date.now());save();net.send({t:'state',s:S});paint();hear()}
function hostPlayer(id,name){return{id,name,tl:[],ans:null,ok:null,on:true}}
const seen={};
async function resolvePv(s){try{const u=await preview(s);return/^https:\/\//.test(u||'')?u:null}catch(e){return null}}
async function freshPv(){if(!R?.host||!R.song||Date.now()-lastPv<10000)return;lastPv=Date.now();const r=S.round,u=await resolvePv(R.song);if(u&&S?.round===r){S.pv=u;push()}}
function deck(){
 const all=songs().filter(s=>s.title&&+s.year&&(R.set==='all'||(R.set==='new'?+s.year>=1980:s.kind===R.set)));
 let left=all.filter(s=>!R.used.includes(s.id));if(left.length<8){R.used=[];left=all}
 return left;
}
function draw(){const d=deck(),s=d[Math.random()*d.length|0];if(s)R.used.push(s.id);return s}
function deal(p){const s=draw();p.tl=s?[card(s)]:[];p.ans=p.ok=null}
async function next(first){
 if(busy)return;busy=true;paint();
 let s=null,pv=null;
 for(let i=0;i<8&&!pv&&R;i++){s=draw();if(!s)break;pv=await resolvePv(s)}
 busy=false;if(!R||!S)return;
 if(!pv){toast('No pude cargar canciones. Revisa tu internet y prueba de nuevo.');paint();return}
 if(first){S.players=S.players.filter(p=>p.on);S.players.forEach(deal);S.winners=[]}
 lastPv=Date.now();R.song={id:s.id,title:s.title,artist:s.artist,year:s.year,dz:s.dz};
 S.players.forEach(p=>{p.ans=p.ok=null;if(!p.tl.length)deal(p)});
 Object.assign(S,{phase:'play',round:S.round+1,pv,frac:Math.random(),song:null});sel=null;push();
}
function reveal(){
 if(S.phase!=='play')return;const y=+R.song.year;
 for(const p of S.players){p.ok=p.ans!==null&&fits(p.tl,p.ans,y);if(p.ok)p.tl.splice(p.ans,0,{...card(R.song),r:S.round})}
 S.song={...R.song};const top=Math.max(...S.players.map(p=>p.tl.length));
 S.phase='reveal';if(top>=S.goal){S.phase='end';S.winners=S.players.filter(p=>p.tl.length===top).map(p=>p.id)}
 quiet();push();
}
function place(id,r,i){
 const p=S.players.find(x=>x.id===id);
 if(S.phase!=='play'||r!==S.round||!p||p.ans!==null||!Number.isInteger(i)||i<0||i>p.tl.length)return;
 p.ans=i;push();check();
}
const check=()=>{if(S.phase==='play'&&S.players.every(p=>p.ans!==null||!p.on))reveal()};
function hostMsg(m){
 const p=S.players.find(x=>x.id===m.f);
 if(m.t==='hello'){
  const name=cleanName(m.name)||'Jugador';seen[m.f]=Date.now();
  if(p){const same=p.on&&p.name===name;p.on=true;p.name=name;if(!same){push();return}if(m.v!==S.v)net.send({t:'state',s:S,to:m.f});return}
  if(S.players.length>=MAX){net.send({t:'full',to:m.f});return}
  const n=hostPlayer(m.f,name);if(S.phase!=='lobby')deal(n);S.players.push(n);push();return;
 }
 if(!p)return;seen[m.f]=Date.now();
 if(m.t==='place')place(m.f,m.r,m.i);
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
 if(S&&m.s.round!==S.round)sel=null;
 const wasPlay=S?.phase==='play';S=m.s;if(wasPlay&&S.phase!=='play')quiet();
 if(first)save();paint();hear();
}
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
 if(R.host){S.players.forEach(p=>seen[p.id]=Date.now());const p=mePl();if(p){p.name=r.name;p.on=true}}
 const n=net=new Net(r.code,r.me,m=>{if(net===n)R.host?hostMsg(m):guestMsg(m)},up=>{if(net!==n)return;const was=link;link=up;if(up){R.host?net.send({t:'state',s:S}):hello()}if(was!==up)paint()});
 if(location.hash!=='#sala='+r.code)history.replaceState(null,'','#sala='+r.code);
 paint();hear();stayAwake();
 try{await n.start()}catch(e){if(net===n)quit(e.message==='lib'?'No pude cargar la conexión. Revisa tu internet.':'Este navegador no permite partidas online.')}
}
function create(name,set){
 const me=rnd(12),code=rnd(CODE);
 return enter({code,me,name,host:true,hostId:me,set,used:[],song:null,state:{v:0,host:me,phase:'lobby',round:0,goal:10,len:clipLen(),pv:'',frac:0,song:null,winners:[],players:[hostPlayer(me,name)]}});
}
function join(name,code){const o=saved();return enter(o&&o.code===code?{...o,name}:{code,me:rnd(12),name,host:false,hostId:null})}
function quit(msg){
 quiet();const n=net;net=null;forget();setTimeout(()=>n?.stop(),600);wake?.release?.().catch(()=>{});wake=null;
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
 box.innerHTML='<div class="sec"><h2 class="oh">Jugar online</h2><p class="note">Cada persona juega desde su teléfono, en la misma pieza o a distancia. Suena la misma canción para todos y cada uno la ubica en su propia línea de tiempo.</p>'+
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
function paintWait(){const e=$('#oWait');if(!e)return;const t=waitText();if(e.textContent!==t)e.textContent=t;e.hidden=!t}
function people(){
 return'<ul class="opeople">'+[...S.players].sort((a,b)=>b.tl.length-a.tl.length).map(p=>{
  const st=!p.on?'desconectado':S.phase==='play'?(p.ans!==null?'listo':'pensando'):S.phase==='lobby'?(p.id===S.host?'creó la sala':''):p.ok?'acertó':p.ans===null?'sin respuesta':'falló';
  return'<li class="'+(p.on?'':'off')+'"><b>'+esc(p.name)+(p.id===R.me?' (tú)':'')+'</b><span class="'+(st==='acertó'||st==='listo'?'ok':'')+'">'+st+'</span>'+(S.phase==='lobby'?'':'<em>'+Number(p.tl.length)+'/'+Number(S.goal)+'</em>')+'</li>'}).join('')+'</ul>';
}
function line(p,pick){
 const slot=i=>{const a=p.tl[i-1],b=p.tl[i],t=!a?'Antes de '+Number(b.y):!b?'Después de '+Number(a.y):a.y===b.y?'En '+Number(a.y):'Entre '+Number(a.y)+' y '+Number(b.y);return'<button class="oslot" data-i="'+i+'" aria-pressed="'+(sel===i)+'">'+t+'</button>'};
 let h=pick?slot(0):'';
 p.tl.forEach((c,i)=>{h+='<div class="ocard'+(c.r===S.round&&S.phase!=='play'?' new':'')+'"><b>'+Number(c.y)+'</b><span>'+esc(c.t)+'<small>'+esc(c.a)+'</small></span></div>'+(pick?slot(i+1):'')});
 return'<div class="oline">'+h+'</div>';
}
function paint(){
 $('#bOnline').textContent=R?'Volver a la sala '+R.code:'Jugar online';
 if(!visible)return;
 if(!R){formView();return}
 const w='<p class="omsg" id="oWait" role="status" hidden></p>',out=btn('oLeave',R.host?(closing?'¿Cerrar para todos? Toca otra vez':'Cerrar la sala'):'Salir de la sala','oquiet');
 let h='';const me=mePl();
 if(!S)h='<h2 class="oh">Sala '+esc(R.code)+'</h2>'+w+out;
 else if(S.phase==='lobby'){
  h='<h2 class="oh">Sala abierta</h2>'+w+'<div class="panel oinvite"><span class="note">Código de la sala</span><div class="ocode">'+esc(R.code)+'</div><div id="oQr" role="img" aria-label="Código QR para entrar a la sala"></div>'+btn('oShare','Enviar invitación',R.host&&S.players.length>1?'':'sun')+'</div>'+
   '<h3 class="oh3">Jugadores ('+S.players.length+')</h3>'+people()+
   (R.host?btn('oStart',busy?'Buscando canción…':'Empezar partida','main big',busy||S.players.length<2)+'<p class="note">'+(S.players.length<2?'Podrás empezar cuando entre alguien más. ':'')+'Gana quien junte primero '+Number(S.goal)+' cartas. Deja esta página abierta: tu teléfono lleva la partida.</p>':'<p class="note">La partida parte cuando '+esc(hostName())+' la empiece.</p>')+out;
 }else if(S.phase==='play'){
  const done=!me||me.ans!==null;
  h=w+'<h2 class="oh">'+(done?'Respuesta enviada':'¿Dónde va esta canción?')+'</h2><div class="row"><button id="oHear" class="sun">Escuchar</button><span class="note" id="oSnd" role="status">'+esc(sndMsg)+'</span></div>'+
   (done?'<p class="note">Esperando a los demás.</p>'+people():line(me,true)+'<div class="obar">'+btn('oOk',sel===null?'Elige un lugar':'Confirmar','main big',sel===null)+'</div>'+people())+
   (R.host&&done?btn('oSkip','Revelar sin esperar'):'')+out;
 }else{
  const s=S.song,end=S.phase==='end',win=S.players.filter(p=>S.winners.includes(p.id)).map(p=>p.id===R.me?'tú':p.name),mine=S.winners.includes(R.me);
  h=w+(end?'<h2 class="oh">'+(win.length>1?'Empate: ganaron '+esc(win.join(' y ')):mine?'¡Ganaste!':'Ganó '+esc(win[0]))+'</h2>':'<h2 class="oh">'+(me?.ok?'¡Bien! La carta es tuya':me?.ans===null?'No alcanzaste a responder':'No iba ahí')+'</h2>')+
   '<div class="reveal"><div id="oArt"></div><div class="yr">'+esc(s.year)+'</div><div class="tt">'+esc(s.title)+'</div><div>'+esc(s.artist)+'</div></div>'+
   '<div class="row"><button id="oHear">Escuchar otra vez</button><span class="note" id="oSnd" role="status"></span></div>'+
   (R.host?btn('oNext',busy?'Buscando canción…':end?'Jugar otra vez':'Siguiente canción','main big',busy):'<p class="note">'+esc(hostName())+' pasa a la siguiente '+(end?'partida':'canción')+'.</p>')+
   people()+(me?'<h3 class="oh3">Tu línea de tiempo</h3>'+line(me,false):'')+out;
 }
 const y=scrollY,hold=box.dataset.k===S?.phase+':'+S?.round;box.dataset.k=S?.phase+':'+S?.round;
 box.innerHTML='<div class="sec oroom">'+h+'</div>';scrollTo(0,hold?y:0);paintWait();
 const on=(id,f)=>{const e=$('#'+id);if(e)e.onclick=f};
 on('oLeave',leave);on('oShare',share);on('oStart',()=>next(true));on('oNext',()=>next(S.phase==='end'));on('oSkip',reveal);on('oHear',sound);
 on('oOk',()=>{if(sel===null)return;if(R.host){place(R.me,S.round,sel);return}
  /* Resend until the state shows the answer: a message can be lost while reconnecting. */
  const r=S.round,i=sel,go=n=>{if(!net||!S||S.round!==r||S.phase!=='play'||mePl()?.ans!==null){return}if(n>20){paint();toast('No se pudo enviar. Confirma otra vez.');return}net.send({t:'place',r,i});setTimeout(()=>go(n+1),1500)};
  $('#oOk').disabled=true;$('#oOk').textContent='Enviando…';go(0)});
 box.querySelectorAll('.oslot').forEach(b=>b.onclick=()=>{sel=+b.dataset.i;box.querySelectorAll('.oslot').forEach(x=>x.setAttribute('aria-pressed',String(x===b)));const o=$('#oOk');o.disabled=false;o.textContent='Confirmar'});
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
