// Links the phones. Every phone keeps the whole game; changes go through public MQTT relays, scrambled with a key that only the invite link carries.
const BROKERS=window.LD_BROKERS||['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt','wss://test.mosquitto.org:8081/mqtt'];
const u8=s=>new TextEncoder().encode(s),cat=(...a)=>{const o=new Uint8Array(a.reduce((n,x)=>n+x.length,0));let i=0;for(const x of a){o.set(x,i);i+=x.length}return o};
const str=s=>{const b=u8(s);return cat([b.length>>8,b.length&255],b)},pkt=(h,...body)=>{const b=cat(...body),l=[];let n=b.length;do{let d=n%128;n=n/128|0;l.push(n?d|128:d)}while(n);return cat([h],l,b)};
const rnd=n=>btoa(String.fromCharCode(...crypto.getRandomValues(new Uint8Array(n)))).replace(/\+/g,'-').replace(/\//g,'_').replace(/=/g,'');
class Relay{
constructor(url,topic,msg,state){Object.assign(this,{url,topic,msg,state,up:false,wait:1000});this.open();setInterval(()=>this.beat(),5000)}
open(){clearTimeout(this.t);const old=this.ws;let ws;this.ws=null;if(old)try{old.close()}catch{}this.set(false);this.buf=new Uint8Array();this.rx=this.born=this.pinged=Date.now();
 try{ws=new WebSocket(this.url,'mqtt')}catch{return this.retry()}this.ws=ws;ws.binaryType='arraybuffer';
 ws.onopen=()=>ws.send(pkt(0x10,str('MQTT'),[4,2,0,60],str('ld'+rnd(9).replace(/[-_]/g,'x'))));
 ws.onmessage=e=>{if(this.ws!==ws)return;this.rx=Date.now();this.buf=cat(this.buf,new Uint8Array(e.data));this.read()};
 ws.onclose=()=>{if(this.ws===ws){this.ws=null;this.set(false);this.retry()}}}
retry(){clearTimeout(this.t);this.t=setTimeout(()=>this.open(),this.wait);this.wait=Math.min(this.wait*1.7,15000)}
set(v){if(this.up!==v){this.up=v;if(v)this.wait=1000;this.state(v)}}
read(){for(;;){const b=this.buf;if(b.length<2)return;let n=0,m=1,i=1,d;do{if(i>=b.length)return;d=b[i++];n+=(d&127)*m;m*=128}while(d&128);if(b.length<i+n)return;const p=b.slice(i,i+n),h=b[0]>>4;this.buf=b.slice(i+n);
 if(h===2){if(p[1]===0)this.ws.send(pkt(0x82,[0,1],str(this.topic),[0]));else return this.ws.close()}else if(h===9)this.set(true);else if(h===3)this.msg(p.slice(2+(p[0]<<8|p[1])))}}
beat(){const n=Date.now();if(!this.ws)return;if(!this.up){if(n-this.born>9000)this.open();return}if(n-this.pinged>40000||n-this.rx>32000&&n-this.pinged<20000&&this.asked)return this.open();if(n-this.rx>15000||n-this.pinged>20000){this.pinged=n;this.asked=true;this.raw([0xC0,0])}else this.asked=false}
raw(b){try{if(this.ws?.readyState===1)this.ws.send(new Uint8Array(b))}catch{}}
pub(b){if(this.up)this.raw(pkt(0x30,str(this.topic),b))}
kick(){this.wait=1000;if(!this.up||Date.now()-this.rx>9000)this.open()}}
class Room{
// store: key -> [value,time,author]. The newest entry wins, except "|at|" keys (steps in the game), where the first one does.
constructor(secret,me,saved,changed){Object.assign(this,{secret,me,changed,relays:[],seen:new Set(),peers:{},lastAsk:0});this.m=new Map(saved||[]);this.start()}
async start(){const h=async s=>new Uint8Array(await crypto.subtle.digest('SHA-256',u8(s)));this.key=await crypto.subtle.importKey('raw',await h('key:'+this.secret),'AES-GCM',false,['encrypt','decrypt']);
 const topic='liarsdict/'+[...(await h('room:'+this.secret)).slice(0,12)].map(x=>x.toString(16).padStart(2,'0')).join('');
 this.relays=BROKERS.map(b=>new Relay(b,topic,x=>this.recv(x),v=>{if(v){this.mine();this.hi();this.ask(true)}this.changed()}));setInterval(()=>{if(!document.hidden)this.hi()},6000);
 const wake=()=>{if(document.hidden)return;this.relays.forEach(r=>r.kick());this.hi();this.ask(true);this.changed()};document.addEventListener('visibilitychange',wake);addEventListener('pageshow',wake);addEventListener('online',wake)}
mine(){for(const[k,e]of this.m)if(e[2]===this.me&&k[0]==='i')this.send({k:'set',p:this.me,e:[[k,...e]]});const e=[...this.m].filter(([k,x])=>x[2]===this.me&&k[0]!=='i').map(([k,x])=>[k,...x]);if(e.length)this.send({k:'set',p:this.me,e})}
get up(){return this.relays.filter(r=>r.up).length}
digest(){let d=0;for(const[k,e]of this.m){let h=5381;for(const c of k+e[1]+e[2])h=(h*33^c.charCodeAt(0))>>>0;d=(d+h)>>>0}return d+'.'+this.m.size}
hi(){this.send({k:'hi',p:this.me,d:this.digest()})}
async send(o){if(!this.key)return;const iv=crypto.getRandomValues(new Uint8Array(12)),b=cat(iv,new Uint8Array(await crypto.subtle.encrypt({name:'AES-GCM',iv},this.key,u8(JSON.stringify(o)))));this.mark(b);this.relays.forEach(r=>r.pub(b))}
mark(b){const id=String.fromCharCode(...b.slice(0,12));if(this.seen.has(id))return false;this.seen.add(id);if(this.seen.size>3000)this.seen=new Set([...this.seen].slice(-1500));return true}
async recv(b){if(b.length<29||!this.mark(b))return;let o;try{o=JSON.parse(new TextDecoder().decode(await crypto.subtle.decrypt({name:'AES-GCM',iv:b.slice(0,12)},this.key,b.slice(12))))}catch{return}
 if(typeof o.p==='string'&&o.p!==this.me)this.peers[o.p]=Date.now();
 if(o.k==='hi'){if(o.d!==this.digest())this.ask()}
 else if(o.k==='ask'&&o.h&&typeof o.h==='object'){const t=performance.now();setTimeout(()=>this.answer(o.h,t),Math.random()*300)}
 else if(o.k==='set'&&Array.isArray(o.e)){for(const x of o.e)if(Array.isArray(x))(this.told??={})[x[0]+x[2]]=performance.now();this.merge(o.e)}}
ask(now){const n=Date.now();clearTimeout(this.at);if(!now&&n-this.lastAsk<1000){this.at=setTimeout(()=>this.ask(),1050-n+this.lastAsk);return}this.lastAsk=n;this.send({k:'ask',p:this.me,h:Object.fromEntries([...this.m].map(([k,e])=>[k,e[1]]))})}
answer(have,t0){const out=[];for(const[k,e]of this.m){const h=have[k];if(h!=null&&(this.first(k)?h<=e[1]:h>=e[1])||this.told?.[k+e[1]]>t0)continue;(this.told??={})[k+e[1]]=performance.now();if(k[0]==='i')this.send({k:'set',p:this.me,e:[[k,...e]]});else out.push([k,...e])}if(out.length)this.send({k:'set',p:this.me,e:out})}
first(k){return k.includes('|at|')}
merge(list){let ch=false;list=list.filter(x=>Array.isArray(x)&&x.length===4&&typeof x[0]==='string'&&Number.isFinite(x[2])&&typeof x[3]==='string').sort((a,b)=>(b[0]==='g')-(a[0]==='g'));
 for(const[k,v,t,b]of list){if(k.includes('|')&&k.split('|')[0]!==this.get('g')?.id)continue;const c=this.m.get(k);if(c&&(this.first(k)?!(t<c[1]||t===c[1]&&b<c[2]):!(t>c[1]||t===c[1]&&b>c[2])))continue;this.m.set(k,[v,t,b]);ch=true;if(k==='g')for(const q of[...this.m.keys()])if(q.includes('|')&&q.split('|')[0]!==v?.id)this.m.delete(q)}
 if(ch){clearTimeout(this.ht);this.ht=setTimeout(()=>this.hi(),700+Math.random()*500);this.changed(true)}}
get(k){return this.m.get(k)?.[0]}
put(...kv){const e=[];for(let i=0;i<kv.length;i+=2){const c=this.m.get(kv[i]);if(this.first(kv[i])&&c)continue;e.push([kv[i],kv[i+1],Math.max(Date.now(),(c?.[1]||0)+1),this.me])}if(!e.length)return;this.merge(e);this.send({k:'set',p:this.me,e})}}
