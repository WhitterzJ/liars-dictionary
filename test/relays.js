// Which free public relays answer? Connects, subscribes, publishes a 20 KB message and times its return.
const { chromium } = require('playwright');
const U = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt', 'wss://www.mqtt-dashboard.com:8884/mqtt', 'wss://test.mosquitto.org:8081/mqtt', 'wss://test.mosquitto.org:8081/', 'wss://mqtt.eclipseprojects.io:443/mqtt', 'wss://mqtt.eclipseprojects.io/mqtt', 'wss://public.mqtthq.com:8084/mqtt', 'wss://public-mqtt-broker.bevywise.com:8443/mqtt'];
(async () => {
  const b = await chromium.launch(), p = await b.newPage(); await p.goto('https://example.com');
  const out = await p.evaluate(us => Promise.all(us.map(u => new Promise(done => {
    const t = Date.now(), log = [], end = x => { log.push(x + ' ' + (Date.now() - t) + 'ms'); done(u + ' : ' + log.join(', ')); };
    const s = x => { const e = new TextEncoder().encode(x); return [e.length >> 8, e.length & 255, ...e]; };
    const pk = (h, d) => { let n = d.length, l = []; do { let k = n % 128; n = n / 128 | 0; l.push(n ? k | 128 : k); } while (n); return new Uint8Array([h, ...l, ...d]); };
    const topic = 'liarsdict/test' + Math.random().toString(36).slice(2), ws = new WebSocket(u, 'mqtt'); ws.binaryType = 'arraybuffer';
    ws.onopen = () => { log.push('open ' + (Date.now() - t)); ws.send(pk(0x10, [...s('MQTT'), 4, 2, 0, 60, ...s('ld' + Math.random().toString(36).slice(2))])); };
    let got = 0;
    ws.onmessage = e => { const a = new Uint8Array(e.data), h = a[0] >> 4; if (h === 2 && !got) { log.push('connack ' + a[3]); ws.send(pk(0x82, [0, 1, ...s(topic), 0])); } else if (h === 9) { log.push('suback ' + a[4]); ws.send(pk(0x30, [...s(topic), ...new Array(20000).fill(65)])); got = 1; } else if (got) { got += a.length; if (got > 20000) end('ECHOED'); } };
    ws.onclose = e => end('closed ' + e.code); setTimeout(() => end('timeout'), 15000);
  }))), U);
  console.log(out.map(x => 'RELAY ' + x).join('\n')); await b.close();
})();
