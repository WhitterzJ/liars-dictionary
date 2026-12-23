// Checks each public relay, then plays two rounds between three browsers over the real relays.
const { chromium } = require('playwright'), http = require('http'), fs = require('fs');
const URL_ = process.env.PAGE || 'http://localhost:8123/';
http.createServer((q, s) => { const f = '.' + q.url.split(/[?#]/)[0].replace(/\/$/, '/index.html'); s.setHeader('content-type', 'text/html'); try { s.end(fs.readFileSync(f)); } catch { s.statusCode = 404; s.end(); } }).listen(8123);
(async () => {
  const b = await chromium.launch(), all = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt', 'wss://test.mosquitto.org:8081/mqtt'];
  const mk = async (u, br) => { const c = await b.newContext({ viewport: { width: 375, height: 720 }, reducedMotion: 'reduce' }); if (br) await c.addInitScript(x => { window.LD_BROKERS = x; }, br); const p = await c.newPage(); p.setDefaultTimeout(30000); p.on('pageerror', e => console.log('PAGE ERROR', e.message)); await p.goto(u); return p; };
  const join = async (p, n) => { await p.fill('#nm', n); await p.click('[data-a=ok]'); };
  const play = async (br, label) => {
    const h = await mk(URL_, br); await h.click('[data-a=new]'); await join(h, 'A'); const P = [h];
    for (const n of ['B', 'C']) { const p = await mk(h.url(), br); await join(p, n); P.push(p); }
    const t = Date.now(); await h.waitForFunction(() => document.querySelectorAll('.crowd>div').length === 3); console.log(label, 'joined in', Date.now() - t, 'ms');
    await h.click('[data-a=start]');
    for (let r = 0; r < 2; r++) {
      const t1 = Date.now();
      for (const p of P) { await p.waitForSelector('#lie'); await p.fill('#lie', 'zog number ' + P.indexOf(p) + ' of a bucket'); await p.click('[data-a=ok]'); }
      for (const p of P) await p.click('[data-a=v]:not([disabled])');
      for (const p of P) { await p.waitForSelector('#boo:not(.roll)'); await p.click('#boo'); }
      for (const p of P) await p.click('[data-a=rd]');
      console.log(label, 'round', r + 1, 'took', Date.now() - t1, 'ms');
    }
    for (const p of P) await p.context().close();
  };
  let bad = 0; const w = await mk(URL_ + 'one/'); console.log('OK   one-phone page:', await w.textContent('h1')); console.log('testing', URL_);
  for (const x of all) await play([x], x).then(() => console.log('OK  ', x), e => { bad++; console.log('FAIL', x, e.message.split('\n')[0]); });
  await play(null, 'all three').then(() => console.log('OK   all three'), e => { bad = 9; console.log('FAIL all three', e.message.split('\n')[0]); });
  process.exit(bad > 1 ? 1 : 0);
})();
