'use strict';

/**
 * CB aracısı sınaması / CB broker self-test (node tools/cb-broker-test.js)
 *
 * Yalnızca yerel ağ (127.0.0.1), yalnızca Node'un yerleşik modülleri. Harici
 * sunucuya bağlanmaz. Sertifika OpenSSL ile (yoksa) CB_TEST_DIR içine üretilir
 * (varsayılan: işletim sistemi geçici dizini). Hepsi geçerse çıkış kodu 0.
 *
 * Kapsam:
 *   • DVPX geçişi (tek parça ve iki parça), TLS yok ise TLS'i kesme
 *   • WebSocket el sıkışı reddi (anahtar yok), kötü parola / kullanıcı
 *   • Kalıcı presence + geç abone, QoS0 ses (+ joker), QoS1 PUBACK
 *   • Vasiyet (abrupt kopma), temiz DISCONNECT'te vasiyet yok, keepalive aşımı
 *   • Aynı kimlik düşürme, tutulan mesajın boş yükle silinmesi, PINGREQ
 *   • chwi/ dışı konu yok sayılır, istemci başına yayın hız sınırı
 *   • wss (TLS) uçtan uca; listen.tls yedeği; cb.enabled=false
 */

const net = require('net');
const tls = require('tls');
const fs = require('fs');
const os = require('os');
const path = require('path');
const crypto = require('crypto');
const { execFileSync } = require('child_process');

const { cbBaslat, _sinama } = require('../src/cb-broker');

/* ── Küçük MQTT / WebSocket istemcisi (yalnızca test) ─────────────────────── */

function u16(n) { const b = Buffer.alloc(2); b.writeUInt16BE(n, 0); return b; }
function dizgi(s) { const b = Buffer.from(s, 'utf8'); return Buffer.concat([u16(b.length), b]); }
function kalan(n) {
  const out = [];
  let x = n;
  do { let d = x % 128; x = Math.floor(x / 128); if (x > 0) { d |= 0x80; } out.push(d); } while (x > 0);
  return Buffer.from(out);
}
function paket(baslik, govde) { return Buffer.concat([Buffer.from([baslik]), kalan(govde.length), govde]); }

function connectPaketi(o) {
  let bayrak = 0;
  if (o.temiz !== false) { bayrak |= 0x02; }
  if (o.kullanici !== undefined) { bayrak |= 0x80; }
  if (o.parola !== undefined) { bayrak |= 0x40; }
  if (o.vasiyet) { bayrak |= 0x04 | (o.vasiyet.qos << 3) | (o.vasiyet.tut ? 0x20 : 0); }
  let g = Buffer.concat([dizgi('MQTT'), Buffer.from([4, bayrak]), u16(o.surev || 0), dizgi(o.kimlik)]);
  if (o.vasiyet) {
    g = Buffer.concat([g, dizgi(o.vasiyet.konu), u16(o.vasiyet.yuk.length), o.vasiyet.yuk]);
  }
  if (o.kullanici !== undefined) { g = Buffer.concat([g, dizgi(o.kullanici)]); }
  if (o.parola !== undefined) { g = Buffer.concat([g, dizgi(o.parola)]); }
  return paket(0x10, g);
}

function yayinPaketi(konu, yuk, qos, tut, pid) {
  const bayrak = 0x30 | (qos << 1) | (tut ? 1 : 0);
  const parcalar = [dizgi(konu)];
  if (qos > 0) { parcalar.push(u16(pid)); }
  parcalar.push(Buffer.from(yuk));
  return paket(bayrak, Buffer.concat(parcalar));
}

function abonePaketi(pid, filtreler) {
  const parcalar = [u16(pid)];
  for (const [f, q] of filtreler) { parcalar.push(dizgi(f), Buffer.from([q])); }
  return paket(0x82, Buffer.concat(parcalar));
}

function aboneBitirPaketi(pid, filtreler) {
  const parcalar = [u16(pid)];
  for (const f of filtreler) { parcalar.push(dizgi(f)); }
  return paket(0xa2, Buffer.concat(parcalar));
}

class Istemci {
  constructor(soket) {
    this.soket = soket;
    this.kuyruk = [];
    this.bekleyen = [];
    this.wsTampon = Buffer.alloc(0);
    this.mq = Buffer.alloc(0);
    this.el = Buffer.alloc(0);
    this.wsTamam = false;
    this.kapandi = false;
    soket.on('data', (d) => this.veri(d));
    soket.on('error', () => {});
    soket.on('close', () => { this.kapandi = true; this.olay({ t: 'CLOSE' }); });
  }

  olay(e) {
    const i = this.bekleyen.findIndex((w) => w.p(e));
    if (i >= 0) {
      const w = this.bekleyen.splice(i, 1)[0];
      clearTimeout(w.t);
      w.r(e);
    } else {
      this.kuyruk.push(e);
    }
  }

  bekle(p, ms) {
    const i = this.kuyruk.findIndex(p);
    if (i >= 0) { return Promise.resolve(this.kuyruk.splice(i, 1)[0]); }
    return new Promise((res, rej) => {
      const w = { p, r: res };
      w.t = setTimeout(() => {
        this.bekleyen = this.bekleyen.filter((x) => x !== w);
        rej(new Error(`zaman asimi / timeout (${ms} ms)`));
      }, ms || 3000);
      this.bekleyen.push(w);
    });
  }

  /** ms süresince eşleşen tüm olayları toplar. */
  async topla(p, ms) {
    const cikti = [];
    const bitis = Date.now() + ms;
    for (;;) {
      const kalanMs = bitis - Date.now();
      if (kalanMs <= 0) { break; }
      try { cikti.push(await this.bekle(p, kalanMs)); } catch (e) { break; }
    }
    return cikti;
  }

  veri(d) {
    if (!this.wsTamam) {
      this.el = Buffer.concat([this.el, d]);
      const son = this.el.indexOf('\r\n\r\n');
      if (son < 0) { return; }
      const bas = this.el.subarray(0, son).toString('latin1');
      const artik = this.el.subarray(son + 4);
      this.el = Buffer.alloc(0);
      this.olay({ t: 'HTTP', bas });
      this.wsTamam = true;
      if (artik.length) { this.wsAl(artik); }
      return;
    }
    this.wsAl(d);
  }

  wsAl(d) {
    this.wsTampon = Buffer.concat([this.wsTampon, d]);
    for (;;) {
      const b = this.wsTampon;
      if (b.length < 2) { return; }
      const op = b[0] & 0x0f;
      let len = b[1] & 0x7f;
      let p = 2;
      if (len === 126) { if (b.length < 4) { return; } len = b.readUInt16BE(2); p = 4; }
      else if (len === 127) { if (b.length < 10) { return; } len = b.readUInt32BE(6); p = 10; }
      if (b.length < p + len) { return; }
      const yuk = Buffer.from(b.subarray(p, p + len));
      this.wsTampon = b.subarray(p + len);
      if (op === 0x2) { this.mqttAl(yuk); }
      else if (op === 0x8) { this.olay({ t: 'WSCLOSE', kod: yuk.length >= 2 ? yuk.readUInt16BE(0) : null }); }
    }
  }

  mqttAl(yuk) {
    this.mq = Buffer.concat([this.mq, yuk]);
    for (;;) {
      const b = this.mq;
      if (b.length < 2) { return; }
      let p = 1;
      let len = 0;
      let carpan = 1;
      let tam = false;
      for (let k = 0; k < 4 && p < b.length; k += 1) {
        const x = b[p]; p += 1;
        len += (x & 0x7f) * carpan; carpan *= 128;
        if (!(x & 0x80)) { tam = true; break; }
      }
      if (!tam || b.length < p + len) { return; }
      const g = b.subarray(p, p + len);
      this.mq = b.subarray(p + len);
      this.mqttPaketAl(b[0] >> 4, b[0] & 0x0f, g);
    }
  }

  mqttPaketAl(tip, bayrak, g) {
    if (tip === 2) { return this.olay({ t: 'CONNACK', rc: g[1] }); }
    if (tip === 4) { return this.olay({ t: 'PUBACK', pid: g.readUInt16BE(0) }); }
    if (tip === 13) { return this.olay({ t: 'PINGRESP' }); }
    if (tip === 9) {
      const pid = g.readUInt16BE(0);
      return this.olay({ t: 'SUBACK', pid, kodlar: Array.from(g.subarray(2)) });
    }
    if (tip === 11) { return this.olay({ t: 'UNSUBACK', pid: g.readUInt16BE(0) }); }
    if (tip === 3) {
      const qos = (bayrak >> 1) & 3;
      const n = g.readUInt16BE(0);
      const konu = g.toString('utf8', 2, 2 + n);
      let p = 2 + n;
      let pid = 0;
      if (qos > 0) { pid = g.readUInt16BE(p); p += 2; }
      return this.olay({ t: 'PUBLISH', konu, yuk: g.subarray(p).toString('utf8'), qos, tut: !!(bayrak & 1), pid });
    }
    throw new Error(`beklenmeyen MQTT tipi ${tip}`);
  }

  /** İstemci çerçevesi: maskeli (RFC 6455 §5.3). */
  gonderWs(op, yuk) {
    const n = yuk.length;
    let bas;
    if (n < 126) { bas = Buffer.from([0x80 | op, 0x80 | n]); }
    else { bas = Buffer.alloc(4); bas[0] = 0x80 | op; bas[1] = 0x80 | 126; bas.writeUInt16BE(n, 2); }
    const maske = crypto.randomBytes(4);
    const maskeli = Buffer.alloc(n);
    for (let i = 0; i < n; i += 1) { maskeli[i] = yuk[i] ^ maske[i & 3]; }
    this.soket.write(Buffer.concat([bas, maske, maskeli]));
  }

  mqtt(pk) { this.gonderWs(0x2, pk); }

  kapat() { try { this.soket.destroy(); } catch (e) { /* yok */ } }
}

/** El sıkışma: 101 + Sec-WebSocket-Accept doğrulaması. */
async function wsBaglan(port, opts = {}) {
  const soket = opts.tls
    ? tls.connect({ host: '127.0.0.1', port, rejectUnauthorized: false })
    : net.connect({ host: '127.0.0.1', port });
  const c = new Istemci(soket);
  await new Promise((res, rej) => {
    soket.once(opts.tls ? 'secureConnect' : 'connect', res);
    soket.once('error', rej);
  });
  const anahtar = crypto.randomBytes(16).toString('base64');
  soket.write(`GET /mqtt HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n`
    + `Sec-WebSocket-Key: ${anahtar}\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: mqtt\r\n\r\n`);
  const h = await c.bekle((e) => e.t === 'HTTP', 3000);
  const beklenen = crypto.createHash('sha1')
    .update(anahtar + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  if (!h.bas.startsWith('HTTP/1.1 101')) { throw new Error(`101 bekleniyordu: ${h.bas.split('\r\n')[0]}`); }
  if (!h.bas.includes(`Sec-WebSocket-Accept: ${beklenen}`)) { throw new Error('Accept anahtari yanlis'); }
  if (!/Sec-WebSocket-Protocol: mqtt/.test(h.bas)) { throw new Error('mqtt alt protokolu yankilanmadi'); }
  return c;
}

/** MQTT CONNECT; CONNACK'in rc değerini döndürür. */
async function mqttBaglan(c, o) {
  c.mqtt(connectPaketi(o));
  const ack = await c.bekle((e) => e.t === 'CONNACK', 3000);
  return ack.rc;
}

/* ── Sunucu kurulumu ──────────────────────────────────────────────────────── */

const kayitlar = [];
const kaynaklar = [];

function gunlukYap(ad) {
  const kayit = { warn: [], info: [], error: [], debug: [] };
  kayitlar.push({ ad, kayit });
  return {
    info: (m) => kayit.info.push(String(m)),
    warn: (m) => kayit.warn.push(String(m)),
    error: (m) => kayit.error.push(String(m)),
    debug: (m) => kayit.debug.push(String(m)),
    kayit,
  };
}

/**
 * Sahte DVPX sunucusu + cbBaslat. DVPX işleyicisi, cbBaslat'tan ÖNCE takılır
 * (gerçek reflektördeki sıra gibi).
 */
async function sunucuKur(cfg, ad) {
  const srv = net.createServer();
  srv.on('connection', (s) => {
    let acc = '';
    s.setEncoding('utf8');
    s.on('data', (d) => {
      acc += d;
      let i = acc.indexOf('\n');
      while (i >= 0) {
        const satir = acc.slice(0, i);
        acc = acc.slice(i + 1);
        if (satir === 'DVPX 1') { s.write('DVPX 1 OK test\n'); }
        i = acc.indexOf('\n');
      }
    });
    s.on('error', () => {});
  });
  await new Promise((res) => srv.listen(0, '127.0.0.1', res));
  const log = gunlukYap(ad);
  const tcp = { ad: 'sahte-tcp', sunucu: srv };
  const araci = cbBaslat({ tcp, cfg, log });
  kaynaklar.push(srv);
  return { srv, port: srv.address().port, log, araci };
}

/* ── Sınama çerçevesi ─────────────────────────────────────────────────────── */

const sonuc = [];
let sinaSira = 0;
const acik = [];

async function sina(ad, fn) {
  if (process.env.SINA && !ad.includes(process.env.SINA)) { return; }   // tek sınama: SINA='kanal moderatoru'
  if (process.env.PARCA) {   // paralel koşu: PARCA=0/4 … 3/4 (sınamaların hepsi dört süreçte birer kez koşar)
    const [i, n] = process.env.PARCA.split('/').map(Number);
    if (sinaSira++ % n !== i) { return; }
  }
  try {
    await fn();
    sonuc.push({ ad, ok: true });
  } catch (err) {
    sonuc.push({ ad, ok: false, mesaj: err.message });
  }
}

function esit(a, b, mesaj) {
  if (a !== b) { throw new Error(`${mesaj}: beklenen ${JSON.stringify(b)}, gelen ${JSON.stringify(a)}`); }
}

async function istemci(port, opts) {
  const c = await wsBaglan(port, opts);
  acik.push(c);
  return c;
}

function dvpxSatir(port, parcalar, gecikme) {
  return new Promise((res, rej) => {
    const s = net.connect({ host: '127.0.0.1', port });
    let veri = '';
    const t = setTimeout(() => { s.destroy(); rej(new Error('DVPX yaniti gelmedi')); }, 2000);
    s.setEncoding('utf8');
    s.on('data', (d) => {
      veri += d;
      if (veri.includes('\n')) { clearTimeout(t); s.destroy(); res(veri); }
    });
    s.on('error', (e) => { clearTimeout(t); rej(e); });
    (async () => {
      for (let i = 0; i < parcalar.length; i += 1) {
        s.write(parcalar[i]);
        if (i < parcalar.length - 1) { await new Promise((r) => setTimeout(r, gecikme)); }
      }
    })();
  });
}

/* ── Sınamalar ────────────────────────────────────────────────────────────── */

async function main() {
  const dizin = process.env.CB_TEST_DIR || path.join(os.tmpdir(), 'dvpx-cb-test');
  fs.mkdirSync(dizin, { recursive: true });
  const certYol = path.join(dizin, 'cb-cert.pem');
  const keyYol = path.join(dizin, 'cb-key.pem');
  if (!fs.existsSync(certYol) || !fs.existsSync(keyYol)) {
    execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', keyYol,
      '-out', certYol, '-days', '3', '-subj', '/CN=localhost'], { stdio: 'ignore' });
  }

  // A: TLS var, özel kimlik. B: TLS yok, varsayılan kimlik. C: TLS listen.tls'ten.
  const A = await sunucuKur({ cb: { legacy: true, user: 'u1', password: 'p1', tls: true, tlsCert: certYol, tlsKey: keyYol } }, 'A');
  const B = await sunucuKur({ cb: { legacy: true } }, 'B');
  const C = await sunucuKur({ cb: { legacy: true, tls: true }, listen: { tls: { cert: certYol, key: keyYol } } }, 'C');

  await sina('sunucu bulunamazsa cbBaslat null doner ve uyarir', async () => {
    const log = gunlukYap('bos');
    const r = cbBaslat({ tcp: { x: 1 }, cfg: {}, log });
    esit(r, null, 'donus');
    if (log.kayit.warn.length !== 1) { throw new Error('uyari yok'); }
  });

  await sina('cb.enabled=false ise dokunmaz', async () => {
    const srv = net.createServer();
    const before = srv.listeners('connection').length;
    const r = cbBaslat({ tcp: { s: srv }, cfg: { cb: { enabled: false } }, log: gunlukYap('kapali') });
    esit(r, null, 'donus');
    esit(srv.listeners('connection').length, before, 'dinleyici sayisi');
  });

  await sina('DVPX tek parca gecer (ayni port)', async () => {
    const yanit = await dvpxSatir(A.port, ['DVPX 1\n'], 0);
    esit(yanit, 'DVPX 1 OK test\n', 'yanit');
  });

  await sina('DVPX iki parcada gelen satir gecer', async () => {
    const yanit = await dvpxSatir(A.port, ['DV', 'PX 1\n'], 80);
    esit(yanit, 'DVPX 1 OK test\n', 'yanit');
  });

  await sina('DVPX (TLS yapilandirili sunucuda) gecer', async () => {
    const yanit = await dvpxSatir(B.port, ['DVPX 1\n'], 0);
    esit(yanit, 'DVPX 1 OK test\n', 'yanit');
  });

  await sina('ws: anahtar yoksa 400 ve kapanir', async () => {
    const s = net.connect({ host: '127.0.0.1', port: A.port });
    const veri = await new Promise((res, rej) => {
      let t = '';
      s.setEncoding('utf8');
      s.on('data', (d) => { t += d; });
      s.on('close', () => res(t));
      s.on('error', rej);
      s.write('GET /mqtt HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n'
        + 'Sec-WebSocket-Version: 13\r\n\r\n');
      setTimeout(() => { s.destroy(); rej(new Error('kapanmadi')); }, 3000);
    });
    if (!veri.startsWith('HTTP/1.1 400')) { throw new Error(`400 bekleniyordu: ${veri.slice(0, 40)}`); }
  });

  await sina('CONNECT kotu parola -> rc 4 ve kapanir', async () => {
    const c = await istemci(A.port);
    const rc = await mqttBaglan(c, { kimlik: 'kotu-1', kullanici: 'u1', parola: 'yanlis' });
    esit(rc, 4, 'connack rc');
    await c.bekle((e) => e.t === 'CLOSE' || e.t === 'WSCLOSE', 3000);
  });

  await sina('CONNECT kullanici yok -> rc 5', async () => {
    const c = await istemci(A.port);
    esit(await mqttBaglan(c, { kimlik: 'kotu-2' }), 5, 'connack rc');
  });

  await sina('CONNECT bos clientId -> rc 2', async () => {
    const c = await istemci(A.port);
    esit(await mqttBaglan(c, { kimlik: '', kullanici: 'u1', parola: 'p1' }), 2, 'connack rc');
  });

  await sina('varsayilan kimlik (B) calisir, PINGREQ -> PINGRESP', async () => {
    const c = await istemci(B.port);
    esit(await mqttBaglan(c, { kimlik: 'pg-1', kullanici: 'dvcb', parola: 'dvcb-27MHz' }), 0, 'connack rc');
    c.mqtt(Buffer.from([0xc0, 0x00]));
    await c.bekle((e) => e.t === 'PINGRESP', 2000);
    c.mqtt(Buffer.from([0xe0, 0x00]));
  });

  await sina('kalici presence + geç abone + QoS1 PUBACK', async () => {
    const yayinci = await istemci(A.port);
    esit(await mqttBaglan(yayinci, { kimlik: 'pres-a', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    yayinci.mqtt(yayinPaketi('chwi/p/pres-a', '{"ch":21,"name":"Ali","tx":false}', 1, true, 7));
    const onay = await yayinci.bekle((e) => e.t === 'PUBACK', 2000);
    esit(onay.pid, 7, 'PUBACK pid');

    const gec = await istemci(A.port);
    esit(await mqttBaglan(gec, { kimlik: 'pres-b', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    gec.mqtt(abonePaketi(2, [['chwi/p/+', 1]]));
    const sub = await gec.bekle((e) => e.t === 'SUBACK', 2000);
    esit(sub.kodlar[0], 1, 'verilen QoS');
    const tutulan = await gec.bekle((e) => e.t === 'PUBLISH' && e.konu === 'chwi/p/pres-a', 2000);
    esit(tutulan.tut, true, 'retain bayragi');
    if (!tutulan.yuk.includes('Ali')) { throw new Error('tutulan yuk yanlis'); }
  });

  await sina('QoS0 ses: joker chwi/a/21/+ alir, chwi/a/22 almaz', async () => {
    const dinleyen = await istemci(A.port);
    esit(await mqttBaglan(dinleyen, { kimlik: 'ses-d', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    dinleyen.mqtt(abonePaketi(3, [['chwi/a/21/+', 0]]));
    await dinleyen.bekle((e) => e.t === 'SUBACK', 2000);

    const gonderen = await istemci(A.port);
    esit(await mqttBaglan(gonderen, { kimlik: 'ses-g', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    gonderen.mqtt(yayinPaketi('chwi/a/22/ses-g', 'yanlis-kanal', 0, false, 0));
    gonderen.mqtt(yayinPaketi('chwi/a/21/ses-g', 'dogru-kanal', 0, false, 0));
    const al = await dinleyen.bekle((e) => e.t === 'PUBLISH', 2000);
    esit(al.konu, 'chwi/a/21/ses-g', 'konu');
    esit(al.yuk, 'dogru-kanal', 'yuk');
    esit(al.qos, 0, 'QoS');
  });

  await sina('ozel oda: yalniz davetli duyar, normal kanal ile birbirini etkilemez, yonetici cikinca kapanir', async () => {
    const bekleMs = (ms) => new Promise((r) => setTimeout(r, ms));
    const anahtar = 'ab'.repeat(32);
    A.araci.web.yoneticiler.set(crypto.createHash('sha256').update(anahtar).digest('hex'), { nick: 'ULAK', id: 'ozadmin01' });
    const baglan = async (kimlik, parola) => {
      const c = await istemci(A.port);
      esit(await mqttBaglan(c, { kimlik, kullanici: 'u1', parola: parola || 'p1' }), 0, `rc ${kimlik}`);
      return c;
    };
    const adm = await baglan('chwi-ozadmin01', `p1|${anahtar}`);
    const uye = await baglan('chwi-ozuye0001');
    const yabanci = await baglan('chwi-ozyabanci1');
    const normal = await baglan('chwi-oznormal01');
    // Bildirim aboneliği + özel / normal ses + presence
    adm.mqtt(abonePaketi(1, [['chwi/oz/ozadmin01', 0], ['chwi/a/oozadmin01/+', 0], ['chwi/q/ozadmin01/+', 1]]));
    await adm.bekle((e) => e.t === 'SUBACK', 2000);
    uye.mqtt(abonePaketi(1, [['chwi/oz/ozuye0001', 0]]));
    await uye.bekle((e) => e.t === 'SUBACK', 2000);
    // Yabancı her şeye abone (joker) ve özel konulara yayın dener.
    yabanci.mqtt(abonePaketi(1, [['chwi/#', 0], ['chwi/oz/ozyabanci1', 0]]));
    await yabanci.bekle((e) => e.t === 'SUBACK', 2000);
    normal.mqtt(abonePaketi(1, [['chwi/a/13/+', 0]]));
    await normal.bekle((e) => e.t === 'SUBACK', 2000);
    const pub = (e) => e.t === 'PUBLISH';

    // Yönetici olmayan oda açamaz / davet edemez.
    yabanci.mqtt(yayinPaketi('chwi/oz/ozyabanci1', JSON.stringify({ t: 'ac', ch: 13 }), 0, false, 0));
    await bekleMs(60);
    esit(A.araci.odalar.has('ozyabanci1'), false, 'yonetici olmayan oda acamaz');

    // Yönetici odayı açar, üyeyi davet eder; üye katılır.
    adm.mqtt(yayinPaketi('chwi/oz/ozadmin01', JSON.stringify({ t: 'ac', ch: 13 }), 0, false, 0));
    const acildi = await adm.bekle((e) => pub(e) && e.konu === 'chwi/oz/ozadmin01', 2000);
    esit(JSON.parse(acildi.yuk).t, 'katildi', 'acildi bildirimi');
    adm.mqtt(yayinPaketi('chwi/oz/ozadmin01', JSON.stringify({ t: 'davet', id: 'ozuye0001' }), 0, false, 0));
    const davet = JSON.parse((await uye.bekle((e) => pub(e) && e.konu === 'chwi/oz/ozuye0001', 2000)).yuk);
    esit(`${davet.t},${davet.oda},${davet.ch}`, 'davet,ozadmin01,13', 'davet');
    // Davetsiz katılamaz.
    yabanci.mqtt(yayinPaketi('chwi/oz/ozadmin01', JSON.stringify({ t: 'katil' }), 0, false, 0));
    const red = JSON.parse((await yabanci.bekle((e) => pub(e) && e.konu === 'chwi/oz/ozyabanci1', 2000)).yuk);
    esit(red.t, 'kapandi', 'davetsiz katilamaz');
    uye.mqtt(yayinPaketi('chwi/oz/ozadmin01', JSON.stringify({ t: 'katil' }), 0, false, 0));
    esit(JSON.parse((await uye.bekle((e) => pub(e) && e.konu === 'chwi/oz/ozuye0001', 2000)).yuk).t, 'katildi', 'katildi');
    uye.mqtt(abonePaketi(2, [['chwi/a/oozadmin01/+', 0], ['chwi/q/ozadmin01/+', 1]]));
    await uye.bekle((e) => e.t === 'SUBACK', 2000);

    // Özel ses yalnız üyelere; yabancının özel yayını iletilmez; normal kanal ile aynı anda konuşulur.
    uye.mqtt(yayinPaketi('chwi/q/ozadmin01/ozuye0001', JSON.stringify({ name: 'UYE', ch: 13 }), 1, true, 7));
    adm.mqtt(yayinPaketi('chwi/a/oozadmin01/ozadmin01', 'ozel-1', 0, false, 0));
    normal.mqtt(yayinPaketi('chwi/a/13/oznormal01', 'normal-1', 0, false, 0));
    yabanci.mqtt(yayinPaketi('chwi/a/oozadmin01/ozyabanci1', 'sizma', 0, false, 0));
    await bekleMs(40);
    uye.mqtt(yayinPaketi('chwi/a/oozadmin01/ozuye0001', 'ozel-ustune', 0, false, 0));
    const uyeAldi = (await uye.topla(pub, 300)).map((e) => e.konu + '=' + e.yuk);
    esit(uyeAldi.includes('chwi/a/oozadmin01/ozadmin01=ozel-1'), true, 'uye ozel sesi alir');
    esit(uyeAldi.some((x) => x.includes('sizma') || x.includes('normal-1')), false, 'uye sizma/normal almaz');
    const yabanciAldi = (await yabanci.topla(pub, 200)).map((e) => e.konu + '=' + e.yuk);
    esit(yabanciAldi.some((x) => x.includes('/q/') || x.includes('/a/o')), false, 'yabanci ozeli gormez');
    esit(yabanciAldi.includes('chwi/a/13/oznormal01=normal-1'), true, 'normal kanal calisir');
    const admAldi = (await adm.topla(pub, 200)).map((e) => e.konu + '=' + e.yuk);
    esit(admAldi.includes('chwi/a/oozadmin01/ozuye0001=ozel-ustune'), false, 'ozel kanal kilidi');
    esit(admAldi.some((x) => x.startsWith('chwi/q/ozadmin01/ozuye0001=')), true, 'yonetici uye presence alir');
    const normalAldi = (await normal.topla(pub, 100)).map((e) => e.yuk);
    esit(normalAldi.some((x) => x.startsWith('ozel')), false, 'normal kanal ozeli duymaz');
    // Geç abone olan yabancı saklı özel presence'ı almaz.
    yabanci.mqtt(abonePaketi(3, [['chwi/q/+/+', 1]]));
    await yabanci.bekle((e) => e.t === 'SUBACK', 2000);
    esit((await yabanci.topla(pub, 200)).length, 0, 'sakli ozel presence sizmaz');

    // Yönetici odayı kapatır → üyeye "kapandi"; oda silinir.
    adm.mqtt(yayinPaketi('chwi/oz/ozadmin01', JSON.stringify({ t: 'kapat' }), 0, false, 0));
    const kap = JSON.parse((await uye.bekle((e) => pub(e) && e.konu === 'chwi/oz/ozuye0001', 2000)).yuk);
    esit(kap.t, 'kapandi', 'kapandi bildirimi');
    esit(A.araci.odalar.has('ozadmin01'), false, 'oda silindi');
    esit(A.araci.tutulan.has('chwi/q/ozadmin01/ozuye0001'), false, 'sakli ozel presence silindi');
  });

  await sina('kanal kilidi: konusanin ustune basilamaz, susunca kanal bosalir, Break bipi gecer', async () => {
    const bekleMs = (ms) => new Promise((r) => setTimeout(r, ms));
    const d = await istemci(A.port);
    esit(await mqttBaglan(d, { kimlik: 'kk-d', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    d.mqtt(abonePaketi(3, [['chwi/a/31/+', 0], ['chwi/a/32/+', 0]]));
    await d.bekle((e) => e.t === 'SUBACK', 2000);
    const a1 = await istemci(A.port);
    esit(await mqttBaglan(a1, { kimlik: 'chwi-kilitaaaa1', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    const a2 = await istemci(A.port);
    esit(await mqttBaglan(a2, { kimlik: 'chwi-kilitbbbb2', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    const ses = (e) => e.t === 'PUBLISH' && e.konu.startsWith('chwi/a/');

    // 1) a1 konuşuyor; a2 aynı kanalda üstüne basıyor → a2'nin sesi iletilmez, a1 kesilmez.
    a1.mqtt(yayinPaketi('chwi/a/31/kilitaaaa1', 'a1-1', 0, false, 0));
    await bekleMs(40);
    a2.mqtt(yayinPaketi('chwi/a/31/kilitbbbb2', 'a2-ustune', 0, false, 0));
    a1.mqtt(yayinPaketi('chwi/a/31/kilitaaaa1', 'a1-2', 0, false, 0));
    // Başka kanal etkilenmez.
    a2.mqtt(yayinPaketi('chwi/a/32/kilitbbbb2', 'a2-baska-kanal', 0, false, 0));
    let gelen = (await d.topla(ses, 300)).map((e) => e.yuk).sort();
    esit(gelen.join(','), 'a1-1,a1-2,a2-baska-kanal', 'ustune basma');

    // 2) Break bildirimi yapan a2'nin bipi meşgul kanala geçer; kilidi almaz.
    a1.mqtt(yayinPaketi('chwi/a/31/kilitaaaa1', 'a1-3', 0, false, 0));
    a2.mqtt(yayinPaketi('chwi/p/kilitbbbb2', JSON.stringify({ name: 'KB2', ch: 31, tx: false, brk: 1765000000000 }), 0, false, 0));
    await bekleMs(40);
    a2.mqtt(yayinPaketi('chwi/a/31/kilitbbbb2', 'a2-break', 0, false, 0));
    await bekleMs(40);
    a1.mqtt(yayinPaketi('chwi/a/31/kilitaaaa1', 'a1-4', 0, false, 0));
    gelen = (await d.topla(ses, 300)).map((e) => e.yuk).sort();
    esit(gelen.join(','), 'a1-3,a1-4,a2-break', 'break bipi');

    // 3) Break izni bitince (2,5 sn) ve a1 hâlâ konuşurken a2 yine iletilmez; a1 susunca (600 ms) kanal a2'nin olur.
    for (let i = 0; i < 6; i += 1) { await bekleMs(450); a1.mqtt(yayinPaketi('chwi/a/31/kilitaaaa1', `a1-s${i}`, 0, false, 0)); }
    a2.mqtt(yayinPaketi('chwi/a/31/kilitbbbb2', 'a2-yine-ustune', 0, false, 0));
    gelen = (await d.topla(ses, 300)).map((e) => e.yuk);
    esit(gelen.includes('a2-yine-ustune'), false, 'break izni bitti');
    await bekleMs(700);
    a2.mqtt(yayinPaketi('chwi/a/31/kilitbbbb2', 'a2-sira-bende', 0, false, 0));
    await bekleMs(40);
    a1.mqtt(yayinPaketi('chwi/a/31/kilitaaaa1', 'a1-gec', 0, false, 0));
    gelen = (await d.topla(ses, 300)).map((e) => e.yuk);
    esit(gelen.join(','), 'a2-sira-bende', 'kanal devri');

    // 4) Konuşan koparsa kanal hemen boşalır.
    a2.kapat();
    await bekleMs(80);
    a1.mqtt(yayinPaketi('chwi/a/31/kilitaaaa1', 'a1-kopunca', 0, false, 0));
    gelen = (await d.topla(ses, 300)).map((e) => e.yuk);
    esit(gelen.join(','), 'a1-kopunca', 'kopunca bosalir');
    d.kapat(); a1.kapat();
  });

  await sina('sstv: sst bildiren resim kilide katilmaz; konusan ve resim birbirini kesmez, yalniz SSTV kanallarinda', async () => {
    const bekleMs = (ms) => new Promise((r) => setTimeout(r, ms));
    const d = await istemci(A.port);
    esit(await mqttBaglan(d, { kimlik: 'ss-d', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    d.mqtt(abonePaketi(3, [['chwi/a/24/+', 0], ['chwi/a/33/+', 0]]));
    await d.bekle((e) => e.t === 'SUBACK', 2000);
    const s = await istemci(A.port);
    esit(await mqttBaglan(s, { kimlik: 'chwi-sstvaaaa1', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    const k = await istemci(A.port);
    esit(await mqttBaglan(k, { kimlik: 'chwi-sstvbbbb2', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    const k2 = await istemci(A.port);
    esit(await mqttBaglan(k2, { kimlik: 'chwi-sstvcccc3', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    const ses = (e) => e.t === 'PUBLISH' && e.konu.startsWith('chwi/a/');

    // 1) Resim sürerken k konuşur: ikisi de iletilir; k kanalı tutar, k2 yine k'nin üstüne basamaz.
    s.mqtt(yayinPaketi('chwi/p/sstvaaaa1', JSON.stringify({ name: 'SS1', ch: 24, tx: true, sst: true }), 0, false, 0));
    await bekleMs(40);
    s.mqtt(yayinPaketi('chwi/a/24/sstvaaaa1', 's-1', 0, false, 0));
    await bekleMs(40);
    k.mqtt(yayinPaketi('chwi/a/24/sstvbbbb2', 'k-1', 0, false, 0));
    await bekleMs(40);
    s.mqtt(yayinPaketi('chwi/a/24/sstvaaaa1', 's-2', 0, false, 0));
    k2.mqtt(yayinPaketi('chwi/a/24/sstvcccc3', 'k2-ustune', 0, false, 0));
    let gelen = (await d.topla(ses, 300)).map((e) => e.yuk).sort();
    esit(gelen.join(','), 'k-1,s-1,s-2', 'resim + konusma');

    // 2) SSTV kanalı olmayan kanalda "sst" kilidi aşmaz.
    k.mqtt(yayinPaketi('chwi/a/33/sstvbbbb2', 'k-33', 0, false, 0));
    await bekleMs(40);
    s.mqtt(yayinPaketi('chwi/a/33/sstvaaaa1', 's-33', 0, false, 0));
    gelen = (await d.topla(ses, 300)).map((e) => e.yuk).sort();
    esit(gelen.join(','), 'k-33', 'yalniz sstv kanallari');

    // 3) Resim bitti (tx:false): s artık sıradan konuşan gibi kilide takılır.
    s.mqtt(yayinPaketi('chwi/p/sstvaaaa1', JSON.stringify({ name: 'SS1', ch: 24, tx: false }), 0, false, 0));
    await bekleMs(40);
    k.mqtt(yayinPaketi('chwi/a/24/sstvbbbb2', 'k-2', 0, false, 0));
    await bekleMs(40);
    s.mqtt(yayinPaketi('chwi/a/24/sstvaaaa1', 's-ses', 0, false, 0));
    gelen = (await d.topla(ses, 300)).map((e) => e.yuk).sort();
    esit(gelen.join(','), 'k-2', 'resim bitince kilit');
    d.kapat(); s.kapat(); k.kapat(); k2.kapat();
  });

  await sina('yonetici ustune konus: ovr ile kanali alir, konusan dusurulur; yonetici olmayan ovr ise yaramaz', async () => {
    const bekleMs = (ms) => new Promise((r) => setTimeout(r, ms));
    const anahtar = 'cd'.repeat(32);
    A.araci.web.yoneticiler.set(crypto.createHash('sha256').update(anahtar).digest('hex'), { nick: 'ULAK', id: 'ovradmin01' });
    A.araci.web.korunan.add('ULAK');
    const baglan = async (kimlik, parola) => {
      const c = await istemci(A.port);
      esit(await mqttBaglan(c, { kimlik, kullanici: 'u1', parola: parola || 'p1' }), 0, `rc ${kimlik}`);
      return c;
    };
    const d = await baglan('ovr-dinleyen');
    d.mqtt(abonePaketi(5, [['chwi/a/33/+', 0]]));
    await d.bekle((e) => e.t === 'SUBACK', 2000);
    const kon = await baglan('chwi-ovrkonusan1');
    kon.mqtt(abonePaketi(6, [['chwi/x/ovrkonusan1', 0]]));
    await kon.bekle((e) => e.t === 'SUBACK', 2000);
    const sahte = await baglan('chwi-ovrsahte001');
    const adm = await baglan('chwi-ovradmin01', `p1|${anahtar}`);
    const ses = (e) => e.t === 'PUBLISH' && e.konu.startsWith('chwi/a/');
    const pres = (c, id, ad, ovr) => c.mqtt(yayinPaketi(`chwi/p/${id}`, JSON.stringify({ name: ad, ch: 33, tx: false, ovr }), 0, false, 0));
    pres(kon, 'ovrkonusan1', 'KONUSAN', false);
    pres(sahte, 'ovrsahte001', 'SAHTE', true);
    pres(adm, 'ovradmin01', 'ULAK', false);
    await bekleMs(60);

    // 1) Yönetici olmayan "ovr" bildirse de üstüne basamaz.
    kon.mqtt(yayinPaketi('chwi/a/33/ovrkonusan1', 'k-1', 0, false, 0));
    await bekleMs(40);
    sahte.mqtt(yayinPaketi('chwi/a/33/ovrsahte001', 's-ustune', 0, false, 0));
    let gelen = (await d.topla(ses, 300)).map((e) => e.yuk);
    esit(gelen.join(','), 'k-1', 'sahte ovr');

    // 2) Yönetici ovr kapalıyken kilit ona da uygulanır.
    kon.mqtt(yayinPaketi('chwi/a/33/ovrkonusan1', 'k-2', 0, false, 0));
    await bekleMs(40);
    adm.mqtt(yayinPaketi('chwi/a/33/ovradmin01', 'y-kapali', 0, false, 0));
    gelen = (await d.topla(ses, 300)).map((e) => e.yuk);
    esit(gelen.join(','), 'k-2', 'ovr kapali');

    // 3) Yönetici ovr açık: kanalı alır, konuşana 'u' dürtmesi gider, konuşanın sesi atılır.
    pres(adm, 'ovradmin01', 'ULAK', true);
    await bekleMs(60);
    kon.mqtt(yayinPaketi('chwi/a/33/ovrkonusan1', 'k-3', 0, false, 0));
    await bekleMs(40);
    adm.mqtt(yayinPaketi('chwi/a/33/ovradmin01', 'y-ustune', 0, false, 0));
    const durt = await kon.bekle((e) => e.t === 'PUBLISH' && e.konu === 'chwi/x/ovrkonusan1', 2000);
    esit(durt.yuk, 'u', 'dusurme durtmesi');
    await bekleMs(40);
    kon.mqtt(yayinPaketi('chwi/a/33/ovrkonusan1', 'k-kesik', 0, false, 0));
    adm.mqtt(yayinPaketi('chwi/a/33/ovradmin01', 'y-devam', 0, false, 0));
    gelen = (await d.topla(ses, 300)).map((e) => e.yuk);
    esit(gelen.join(','), 'k-3,y-ustune,y-devam', 'yonetici ustune konustu');

    // 4) Yönetici konuşurken kesilen istemci geri giremez.
    kon.mqtt(yayinPaketi('chwi/a/33/ovrkonusan1', 'k-geri', 0, false, 0));
    adm.mqtt(yayinPaketi('chwi/a/33/ovradmin01', 'y-son', 0, false, 0));
    gelen = (await d.topla(ses, 300)).map((e) => e.yuk);
    esit(gelen.join(','), 'y-son', 'kesilen geri giremez');
    A.araci.web.korunan.delete('ULAK');
    d.kapat(); kon.kapat(); sahte.kapat(); adm.kapat();
  });

  await sina('moderator: adi korunur, yalniz izinli durtme, yalniz normal kullaniciya; ovr yalniz talkover izniyle; ozel oda yok; yonetici moderatoru durtebilir', async () => {
    const bekleMs = (ms) => new Promise((r) => setTimeout(r, ms));
    const h = (x) => crypto.createHash('sha256').update(x).digest('hex');
    const admAnahtar = 'ef'.repeat(32);
    const modAnahtar = 'a1'.repeat(32);
    const mod2Anahtar = 'b2'.repeat(32);
    A.araci.web.yoneticiler.set(h(admAnahtar), { nick: 'ULAK', id: 'mdadmin001' });
    A.araci.web.korunan.add('ULAK');
    A.araci.web.modKorunan.add('KARTAL');
    A.araci.web.modKorunan.add('SAHLN');   // ŞAHİN iskeleti
    A.araci.web.modlar.set(h(modAnahtar), { nick: 'KARTAL', id: 'mdmod00001', p: new Set(['unlatch', 'message']) });
    A.araci.web.modlar.set(h(mod2Anahtar), { nick: 'ŞAHİN', id: 'mdmod00002', p: new Set(['kick']) });
    const baglan = async (kimlik, parola) => {
      const c = await istemci(A.port);
      esit(await mqttBaglan(c, { kimlik, kullanici: 'u1', parola: parola || 'p1' }), 0, `rc ${kimlik}`);
      return c;
    };
    const abone = async (c, id) => { c.mqtt(abonePaketi(7, [[`chwi/x/${id}`, 0]])); await c.bekle((e) => e.t === 'SUBACK', 2000); };
    const pres = (c, id, ad, ek) => c.mqtt(yayinPaketi(`chwi/p/${id}`, JSON.stringify(Object.assign({ name: ad, ch: 34, tx: false }, ek || {})), 0, false, 0));
    const durtme = (c, id) => c.topla((e) => e.t === 'PUBLISH' && e.konu === `chwi/x/${id}`, 300);

    const nor = await baglan('chwi-mdnormal01'); await abone(nor, 'mdnormal01');
    const adm = await baglan('chwi-mdadmin001', `p1|${admAnahtar}`); await abone(adm, 'mdadmin001');
    const mod = await baglan('chwi-mdmod00001', `p1|${modAnahtar}`); await abone(mod, 'mdmod00001');
    const mod2 = await baglan('chwi-mdmod00002', `p1|${mod2Anahtar}`); await abone(mod2, 'mdmod00002');
    pres(nor, 'mdnormal01', 'NORMAL');
    pres(adm, 'mdadmin001', 'ULAK');
    pres(mod, 'mdmod00001', 'KARTAL');
    pres(mod2, 'mdmod00002', 'ŞAHİN');
    await bekleMs(80);
    esit(mod.kapandi || mod2.kapandi, false, 'moderator kendi adini kullanir');
    esit(A.araci.moderator(Array.from(A.araci.istemciler).find((c) => c.iid === 'mdmod00001')).nick, 'KARTAL', 'moderator dogrulandi');

    // 1) Anahtarsız (ya da başka moderatörün anahtarıyla) moderatör adı kullanılamaz; benzer ad da.
    const sahte = await baglan('chwi-mdsahte001');
    pres(sahte, 'mdsahte001', 'KARTA1');
    await sahte.bekle((e) => e.t === 'CLOSE', 2000);
    const sahte2 = await istemci(A.port);
    esit(await mqttBaglan(sahte2, { kimlik: 'chwi-mdmod00002', kullanici: 'u1', parola: `p1|${modAnahtar}` }), 2, 'moderator kimligi devralinamaz');
    esit(mod2.kapandi, false, 'devralma denemesi moderatoru dusurmedi');

    // 2) İzinli dürtme normal kullanıcıya gider ('u', 'm'); izinsiz 'k' gitmez.
    mod.mqtt(yayinPaketi('chwi/x/mdnormal01', 'u', 0, false, 0));
    let g = (await durtme(nor, 'mdnormal01')).map((e) => e.yuk);
    esit(g.join(','), 'u', 'moderator unlatch');
    mod.mqtt(yayinPaketi('chwi/x/mdnormal01', 'm', 0, false, 0));
    g = (await durtme(nor, 'mdnormal01')).map((e) => e.yuk);
    esit(g.join(','), 'm', 'moderator mesaj');
    mod.mqtt(yayinPaketi('chwi/x/mdnormal01', 'k', 0, false, 0));
    g = (await durtme(nor, 'mdnormal01')).map((e) => e.yuk);
    esit(g.join(','), '', 'izinsiz kick');
    esit(nor.kapandi, false, 'izinsiz kick baglantiyi kesmedi');

    // 3) Moderatör yöneticiye ve başka moderatöre dürtme gönderemez.
    await bekleMs(1100);   // dusur tekrar penceresi
    mod.mqtt(yayinPaketi('chwi/x/mdadmin001', 'u', 0, false, 0));
    mod.mqtt(yayinPaketi('chwi/x/mdmod00002', 'u', 0, false, 0));
    mod.mqtt(yayinPaketi('chwi/x/mdadmin001', 'm', 0, false, 0));
    esit((await durtme(adm, 'mdadmin001')).length, 0, 'yoneticiye durtme yok');
    esit((await durtme(mod2, 'mdmod00002')).length, 0, 'moderatore durtme yok');

    // 4) Moderatörün "ovr"ı yok sayılır: konuşanın üstüne basamaz.
    const d = await baglan('md-dinleyen');
    d.mqtt(abonePaketi(8, [['chwi/a/34/+', 0]]));
    await d.bekle((e) => e.t === 'SUBACK', 2000);
    pres(mod, 'mdmod00001', 'KARTAL', { ovr: true });
    await bekleMs(60);
    const ses = (e) => e.t === 'PUBLISH' && e.konu.startsWith('chwi/a/');
    nor.mqtt(yayinPaketi('chwi/a/34/mdnormal01', 'n-1', 0, false, 0));
    await bekleMs(40);
    mod.mqtt(yayinPaketi('chwi/a/34/mdmod00001', 'm-ustune', 0, false, 0));
    g = (await d.topla(ses, 300)).map((e) => e.yuk);
    esit(g.join(','), 'n-1', 'moderator ovr yok');

    // 4b) `talkover` izinli moderatör: normal kullanıcının üstüne konuşur (o düşer), diğer moderatörün üstüne konuşamaz.
    A.araci.web.modlar.get(h(modAnahtar)).p.add('talkover');
    await bekleMs(800);   // kilit boşalsın
    Array.from(A.araci.istemciler).find((c) => c.iid === 'mdnormal01').dusurZaman = 0;   // 2. adımdaki düşürmenin tekrar penceresi
    nor.mqtt(yayinPaketi('chwi/a/34/mdnormal01', 'n-2', 0, false, 0));
    await bekleMs(40);
    mod.mqtt(yayinPaketi('chwi/a/34/mdmod00001', 'm-ovr', 0, false, 0));
    const dd = (await durtme(nor, 'mdnormal01')).map((e) => e.yuk).join(',');
    esit(dd, 'u', 'moderator ustune: normal dusurulur');
    nor.mqtt(yayinPaketi('chwi/a/34/mdnormal01', 'n-kesik', 0, false, 0));
    g = (await d.topla(ses, 300)).map((e) => e.yuk);
    esit(g.join(','), 'n-2,m-ovr', 'moderator ustune konustu');
    await bekleMs(800);
    mod2.mqtt(yayinPaketi('chwi/a/34/mdmod00002', 'm2-1', 0, false, 0));
    await bekleMs(40);
    mod.mqtt(yayinPaketi('chwi/a/34/mdmod00001', 'm-ovr2', 0, false, 0));
    g = (await d.topla(ses, 300)).map((e) => e.yuk);
    esit(g.join(','), 'm2-1', 'moderator diger moderatoru kesemez');
    esit((await durtme(mod2, 'mdmod00002')).length, 0, 'moderatore dusurme yok');
    A.araci.web.modlar.get(h(modAnahtar)).p.delete('talkover');
    await bekleMs(800);

    // 5) Moderatör özel oda açamaz.
    mod.mqtt(abonePaketi(9, [['chwi/oz/mdmod00001', 0]]));
    await mod.bekle((e) => e.t === 'SUBACK', 2000);
    mod.mqtt(yayinPaketi('chwi/oz/mdmod00001', JSON.stringify({ t: 'ac', ch: 34 }), 0, false, 0));
    await bekleMs(100);
    esit(A.araci.odalar.has('mdmod00001'), false, 'moderator ozel oda acamaz');

    // 6) Yönetici moderatörü mandaldan düşürebilir; 2. moderatör (kick izni) normal kullanıcıyı kesebilir.
    await bekleMs(1100);
    adm.mqtt(yayinPaketi('chwi/x/mdmod00001', 'u', 0, false, 0));
    g = (await durtme(mod, 'mdmod00001')).map((e) => e.yuk);
    esit(g.join(','), 'u', 'yonetici moderatoru durter');
    mod2.mqtt(yayinPaketi('chwi/x/mdnormal01', 'k', 0, false, 0));
    g = (await durtme(nor, 'mdnormal01')).map((e) => e.yuk);
    esit(g.join(','), 'k', 'moderator kick');
    await nor.bekle((e) => e.t === 'CLOSE', 2000);

    A.araci.web.korunan.delete('ULAK');
    A.araci.web.modKorunan.clear();
    A.araci.web.modlar.clear();
    A.araci.web.yoneticiler.delete(h(admAnahtar));
    d.kapat(); adm.kapat(); mod.kapat(); mod2.kapat();
  });

  await sina('yalnizca chwi/ konulari iletilir (# abonesi)', async () => {
    const d = await istemci(A.port);
    esit(await mqttBaglan(d, { kimlik: 'hash-d', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    d.mqtt(abonePaketi(4, [['#', 0]]));
    await d.bekle((e) => e.t === 'SUBACK', 2000);
    const g = await istemci(A.port);
    await mqttBaglan(g, { kimlik: 'hash-g', kullanici: 'u1', parola: 'p1' });
    g.mqtt(yayinPaketi('dis/konu', 'gizli', 0, false, 0));
    g.mqtt(yayinPaketi('chwi/a/21/hash-g', 'isaretci', 0, false, 0));
    // Önceki testlerden kalan tutulan presence da gelebilir; yalnızca işaretçiyi ara.
    const al = await d.bekle((e) => e.t === 'PUBLISH' && e.yuk === 'isaretci', 2000);
    esit(al.konu, 'chwi/a/21/hash-g', 'konu');
    const dis = await d.topla((e) => e.t === 'PUBLISH' && e.konu.startsWith('dis/'), 200);
    esit(dis.length, 0, 'chwi disi konu iletildi');
  });

  await sina('vasiyet: soket koparsa yayinlanir, tutulan presence silinir', async () => {
    const izleyen = await istemci(A.port);
    await mqttBaglan(izleyen, { kimlik: 'vas-iz', kullanici: 'u1', parola: 'p1' });
    izleyen.mqtt(abonePaketi(5, [['chwi/p/+', 1]]));
    await izleyen.bekle((e) => e.t === 'SUBACK', 2000);

    const w = await istemci(A.port);
    await mqttBaglan(w, {
      kimlik: 'vas-w', kullanici: 'u1', parola: 'p1', surev: 60,
      vasiyet: { konu: 'chwi/p/vas-w', yuk: Buffer.alloc(0), qos: 1, tut: true },
    });
    w.mqtt(yayinPaketi('chwi/p/vas-w', '{"ch":21}', 1, true, 9));
    await w.bekle((e) => e.t === 'PUBACK', 2000);
    await izleyen.bekle((e) => e.t === 'PUBLISH' && e.konu === 'chwi/p/vas-w' && e.yuk === '{"ch":21}', 2000);

    w.kapat();
    const silme = await izleyen.bekle((e) => e.t === 'PUBLISH' && e.konu === 'chwi/p/vas-w' && e.yuk === '', 3000);
    // Canlı iletimde retain=0 (MQTT 3.1.1 §3.3.1.3); silme etkisi aşağıda tutulan kontrolle doğrulanır.
    esit(silme.tut, false, 'canli iletimde retain=0');

    const gec = await istemci(A.port);
    await mqttBaglan(gec, { kimlik: 'vas-gec', kullanici: 'u1', parola: 'p1' });
    gec.mqtt(abonePaketi(6, [['chwi/p/vas-w', 1]]));
    await gec.bekle((e) => e.t === 'SUBACK', 2000);
    const hayalet = await gec.topla((e) => e.t === 'PUBLISH', 400);
    esit(hayalet.length, 0, 'silinmis tutulan yok');
  });

  await sina('temiz DISCONNECT vasiyeti yayinlamaz', async () => {
    const izleyen = await istemci(A.port);
    await mqttBaglan(izleyen, { kimlik: 'dc-iz', kullanici: 'u1', parola: 'p1' });
    izleyen.mqtt(abonePaketi(7, [['chwi/a/31/+', 0]]));
    await izleyen.bekle((e) => e.t === 'SUBACK', 2000);

    const d = await istemci(A.port);
    await mqttBaglan(d, {
      kimlik: 'dc-d', kullanici: 'u1', parola: 'p1',
      vasiyet: { konu: 'chwi/a/31/dc-d', yuk: Buffer.from('VASIYET'), qos: 0, tut: false },
    });
    d.mqtt(Buffer.from([0xe0, 0x00]));
    d.kapat();

    const g = await istemci(A.port);
    await mqttBaglan(g, { kimlik: 'dc-g', kullanici: 'u1', parola: 'p1' });
    g.mqtt(yayinPaketi('chwi/a/31/dc-g', 'ISARET', 0, false, 0));
    const ilk = await izleyen.bekle((e) => e.t === 'PUBLISH', 2000);
    esit(ilk.yuk, 'ISARET', 'vasiyet gelmemeliydi');
  });

  await sina('keepalive asimi vasiyeti yayinlar (1,5 x sure)', async () => {
    const izleyen = await istemci(A.port);
    await mqttBaglan(izleyen, { kimlik: 'ka-iz', kullanici: 'u1', parola: 'p1' });
    izleyen.mqtt(abonePaketi(8, [['chwi/a/41/+', 0]]));
    await izleyen.bekle((e) => e.t === 'SUBACK', 2000);

    const k = await istemci(A.port);
    const t0 = Date.now();
    await mqttBaglan(k, {
      kimlik: 'ka-k', kullanici: 'u1', parola: 'p1', surev: 1,
      vasiyet: { konu: 'chwi/a/41/ka-k', yuk: Buffer.from('KA'), qos: 0, tut: false },
    });
    const v = await izleyen.bekle((e) => e.t === 'PUBLISH' && e.konu === 'chwi/a/41/ka-k', 6000);
    esit(v.yuk, 'KA', 'vasiyet yuku');
    if (Date.now() - t0 < 1400) { throw new Error('keepalive cok erken tetiklendi'); }
  });

  await sina('ayni clientId: eski dusurulur, yenisi kabul edilir', async () => {
    const eski = await istemci(A.port);
    esit(await mqttBaglan(eski, { kimlik: 'dup-1', kullanici: 'u1', parola: 'p1' }), 0, 'eski rc');
    const yeni = await istemci(A.port);
    esit(await mqttBaglan(yeni, { kimlik: 'dup-1', kullanici: 'u1', parola: 'p1' }), 0, 'yeni rc');
    await eski.bekle((e) => e.t === 'CLOSE' || e.t === 'WSCLOSE', 2000);
  });

  await sina('tutulan mesaj bos yukla silinir (abone sonradan gelmez)', async () => {
    const y = await istemci(A.port);
    await mqttBaglan(y, { kimlik: 'sil-y', kullanici: 'u1', parola: 'p1' });
    y.mqtt(yayinPaketi('chwi/p/sil-e', 'var', 1, true, 11));
    await y.bekle((e) => e.t === 'PUBACK', 2000);
    y.mqtt(yayinPaketi('chwi/p/sil-e', '', 1, true, 12));
    await y.bekle((e) => e.t === 'PUBACK', 2000);

    const g = await istemci(A.port);
    await mqttBaglan(g, { kimlik: 'sil-g', kullanici: 'u1', parola: 'p1' });
    g.mqtt(abonePaketi(13, [['chwi/p/sil-e', 1]]));
    await g.bekle((e) => e.t === 'SUBACK', 2000);
    const var_ = await g.topla((e) => e.t === 'PUBLISH', 300);
    esit(var_.length, 0, 'silinen tutulan geldi');
  });

  await sina('tutulan mesaj kotasi: baglanti basina 32 konu, adres basina maxPerIp x 8; silinince yer acilir', async () => {
    const S = await sunucuKur({ cb: { legacy: true, user: 'u1', password: 'p1', maxPerIp: 5 } }, 'K');
    const y = await istemci(S.port);
    esit(await mqttBaglan(y, { kimlik: 'kota-y01', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    const sy = S.araci.kimlikler.get('kota-y01');
    sy.yerel = false; sy.ip = '203.0.113.9';
    const yaz = async (c, konu, yuk, pid) => {
      c.mqtt(yayinPaketi(konu, yuk, 1, true, pid));
      await c.bekle((e) => e.t === 'PUBACK' && e.pid === pid, 2000);
    };
    for (let i = 0; i < 40; i += 1) { await yaz(y, `chwi/y/kotaaaaa${i}_0`, 'x', 100 + i); }
    esit(S.araci.tutulan.size, 32, 'baglanti siniri');
    esit(S.araci.tutIp.get('203.0.113.9'), 32, 'adres sayaci');
    // Var olan konu güncellenir, yeni konu açılmaz
    await yaz(y, 'chwi/y/kotaaaaa0_0', 'yeni', 200);
    esit(S.araci.tutulan.get('digicbserver/y/kotaaaaa0_0').yuk.toString(), 'yeni', 'guncelleme');
    // Silince yer açılır
    await yaz(y, 'chwi/y/kotaaaaa1_0', '', 201);
    esit(S.araci.tutIp.get('203.0.113.9'), 31, 'silince sayac');
    await yaz(y, 'chwi/y/kotaaaaa50_0', 'x', 202);
    esit(S.araci.tutulan.has('digicbserver/y/kotaaaaa50_0'), true, 'yer acildi');
    // Aynı adresten ikinci bağlantı: adres sınırı 5 x 8 = 40
    const z = await istemci(S.port);
    esit(await mqttBaglan(z, { kimlik: 'kota-z01', kullanici: 'u1', parola: 'p1' }), 0, 'rc2');
    const sz = S.araci.kimlikler.get('kota-z01');
    sz.yerel = false; sz.ip = '203.0.113.9';
    for (let i = 0; i < 20; i += 1) { await yaz(z, `chwi/y/kotabbbbb${i}_0`, 'x', 300 + i); }
    esit(S.araci.tutIp.get('203.0.113.9'), 40, 'adres siniri');
    esit(S.araci.tutulan.size, 40, 'depo');
    // Başka adres etkilenmez; kota dolsa da mesaj abonelere yine dağıtılır
    const d = await istemci(S.port);
    esit(await mqttBaglan(d, { kimlik: 'kota-d01', kullanici: 'u1', parola: 'p1' }), 0, 'rc3');
    d.mqtt(abonePaketi(1, [['chwi/y/kotaccccc1_0', 1]]));
    await d.bekle((e) => e.t === 'SUBACK', 2000);
    await yaz(z, 'chwi/y/kotaccccc1_0', 'canli', 400);
    await d.bekle((e) => e.t === 'PUBLISH' && e.yuk === 'canli', 2000);
    esit(S.araci.tutulan.has('digicbserver/y/kotaccccc1_0'), false, 'kota dolu: saklanmadi');
    await yaz(d, 'chwi/y/kotaddddd1_0', 'x', 401);
    esit(S.araci.tutulan.has('digicbserver/y/kotaddddd1_0'), true, 'baska adres yazar');
    // Süresi dolan kayıtlar kotayı geri verir
    for (const k of S.araci.tutulan.values()) { k.ts = 0; }
    S.araci.tutulanSuprur(false);
    esit(S.araci.tutulan.size, 0, 'sure doldu');
    esit(S.araci.tutIp.size, 0, 'adres sayaci sizmadi');
  });

  await sina('yayin suresi siniri: kesintisiz yayin cb.maxTxSec sonra kesilir, kanal bosalir; bekleme sonrasi yeniden konusur; yerel muaf', async () => {
    const bekleMs = (ms) => new Promise((r) => setTimeout(r, ms));
    const S = await sunucuKur({ cb: { legacy: true, user: 'u1', password: 'p1', maxTxSec: 1 } }, 'TOT');
    const d = await istemci(S.port);
    esit(await mqttBaglan(d, { kimlik: 'tot-d', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    d.mqtt(abonePaketi(3, [['chwi/a/7/+', 0]]));
    await d.bekle((e) => e.t === 'SUBACK', 2000);
    const a1 = await istemci(S.port);
    esit(await mqttBaglan(a1, { kimlik: 'chwi-totaaaaa1', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    const a2 = await istemci(S.port);
    esit(await mqttBaglan(a2, { kimlik: 'chwi-totbbbbb2', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    const bul = (parca) => [...S.araci.istemciler].find((x) => String(x.kimlik).includes(parca));
    const s1 = bul('totaaaaa1');
    s1.yerel = false;
    const ses = (e) => e.t === 'PUBLISH' && e.konu.startsWith('chwi/a/');
    // a1 1,6 sn kesintisiz konuşur (sınır 1 sn): sonraki paketler atılır
    const topla = d.topla(ses, 2300);
    for (let i = 0; i < 16; i += 1) { a1.mqtt(yayinPaketi('chwi/a/7/totaaaaa1', `p${i}`, 0, false, 0)); await bekleMs(100); }
    // Kanal boşaldı (600 ms): a1 hâlâ basıyorken a2 konuşabilir
    await bekleMs(650);
    a1.mqtt(yayinPaketi('chwi/a/7/totaaaaa1', 'kesikken', 0, false, 0));
    a2.mqtt(yayinPaketi('chwi/a/7/totbbbbb2', 'a2-konustu', 0, false, 0));
    const gelen = (await topla).map((e) => e.yuk);
    if (!gelen.includes('p0') || !gelen.includes('p9')) { throw new Error('sinirdan onceki ses gelmedi'); }
    esit(gelen.includes('p15'), false, 'sinirdan sonraki ses');
    esit(gelen.includes('kesikken'), false, 'kesikken ses');
    esit(gelen.includes('a2-konustu'), true, 'kanal bosaldi');
    esit(s1.kesik, true, 'kesik');
    // Bekleme (10 sn) dolmadan susup yeniden basarsa yine atılır; dolunca konuşur
    await bekleMs(1700);
    a1.mqtt(yayinPaketi('chwi/a/7/totaaaaa1', 'erken', 0, false, 0));
    esit((await d.topla(ses, 300)).length, 0, 'bekleme suresinde');
    s1.totBekleme = Date.now() - 1;
    await bekleMs(1600);
    a1.mqtt(yayinPaketi('chwi/a/7/totaaaaa1', 'yeniden', 0, false, 0));
    esit((await d.topla(ses, 300)).map((e) => e.yuk).join(','), 'yeniden', 'bekleme sonrasi');
    // Aralıklı konuşan (1,5 sn'den uzun boşluk) hiç kesilmez; yerel bağlantı muaf
    for (let i = 0; i < 14; i += 1) { a2.mqtt(yayinPaketi('chwi/a/7/totbbbbb2', `y${i}`, 0, false, 0)); await bekleMs(100); }
    esit(bul('totbbbbb2').kesik, false, 'yerel muaf');
  });

  await sina('konu sahipligi: baskasinin presence / ses / yol konusuna yayin atilir; kendi konusu gecer; mod dosyadan yeniden baslatmadan degisir', async () => {
    const bekleMs = (ms) => new Promise((r) => setTimeout(r, ms));
    const dosya = path.join(dizin, 'calisma.json');
    fs.writeFileSync(dosya, JSON.stringify({ ownTopics: 'log' }));
    const S = await sunucuKur({ cb: { legacy: true, user: 'u1', password: 'p1', runtimeFile: dosya } }, 'SAH');
    esit(S.araci.ayar.ownTopics, 'log', 'acilista dosyadan');
    const d = await istemci(S.port);
    esit(await mqttBaglan(d, { kimlik: 'sah-d', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    d.mqtt(abonePaketi(3, [['chwi/a/5/+', 0], ['chwi/p/+', 0], ['chwi/y/+', 0]]));
    await d.bekle((e) => e.t === 'SUBACK', 2000);
    const k = await istemci(S.port);
    esit(await mqttBaglan(k, { kimlik: 'chwi-saldirgan1', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    const sk = [...S.araci.istemciler].find((x) => String(x.kimlik).includes('saldirgan1'));
    sk.yerel = false;
    esit(sk.iid, 'saldirgan1', 'kurulum kimligi');
    const hepsi = (e) => e.t === 'PUBLISH';
    const dene = async (ek) => {
      k.mqtt(yayinPaketi('chwi/p/kurbanaaaa1', JSON.stringify({ name: 'SAHTE' + ek, ch: 5 }), 0, false, 0));
      k.mqtt(yayinPaketi('chwi/a/5/kurbanaaaa1', 'sahte-ses' + ek, 0, false, 0));
      k.mqtt(yayinPaketi('chwi/y/kurbanaaaa1_0', 'sahte-yol' + ek, 0, false, 0));
      k.mqtt(yayinPaketi('chwi/p/saldirgan1', JSON.stringify({ name: 'KENDI' + ek, ch: 5 }), 0, false, 0));
      k.mqtt(yayinPaketi('chwi/a/5/saldirgan1', 'kendi-ses' + ek, 0, false, 0));
      k.mqtt(yayinPaketi('chwi/y/saldirgan1_0', 'kendi-yol' + ek, 0, false, 0));
      return (await d.topla(hepsi, 400)).map((e) => e.konu);
    };
    // "log": hepsi geçer, yalnız günlüğe yazılır
    let g = await dene('1');
    esit(g.filter((x) => x.includes('kurbanaaaa1')).length, 3, 'log modunda gecer');
    if (!S.log.kayit.warn.some((m) => m.includes('yalniz kayit'))) { throw new Error('gunluk yok'); }
    // Dosya "enforce" olur: yeniden başlatmadan uygulanır
    fs.writeFileSync(dosya, JSON.stringify({ ownTopics: 'enforce' }));
    const ileri = new Date(Date.now() + 5000); fs.utimesSync(dosya, ileri, ileri);
    S.araci.calismaDosyasiOku();
    esit(S.araci.ayar.ownTopics, 'enforce', 'dosyadan degisti');
    await bekleMs(700);   // kanal kilidi boşalsın
    g = await dene('2');
    esit(g.filter((x) => x.includes('kurbanaaaa1')).length, 0, 'enforce: baskasinin konusu atilir');
    esit(g.filter((x) => x.includes('saldirgan1')).sort().join(','), 'chwi/a/5/saldirgan1,chwi/p/saldirgan1,chwi/y/saldirgan1_0', 'kendi konusu gecer');
    esit(S.araci.tutulan.has('digicbserver/y/kurbanaaaa1_0'), false, 'sahte yol saklanmadi');
    // Yerel bağlantı (anons, köprü) muaf
    sk.yerel = true;
    await bekleMs(700);
    k.mqtt(yayinPaketi('chwi/a/5/kurbanaaaa1', 'yerel', 0, false, 0));
    esit((await d.topla(hepsi, 300)).length, 1, 'yerel muaf');
  });

  await sina('yayin hiz siniri: saniyede 120 (fazlasi dusurulur)', async () => {
    const s = await istemci(A.port);
    await mqttBaglan(s, { kimlik: 'hiz-s', kullanici: 'u1', parola: 'p1' });
    s.mqtt(abonePaketi(14, [['chwi/a/50/+', 0]]));
    await s.bekle((e) => e.t === 'SUBACK', 2000);

    const p = await istemci(A.port);
    await mqttBaglan(p, { kimlik: 'hiz-p', kullanici: 'u1', parola: 'p1' });
    for (let i = 0; i < 150; i += 1) { p.mqtt(yayinPaketi('chwi/a/50/hiz-p', `#${i}`, 0, false, 0)); }
    const alinan = await s.topla((e) => e.t === 'PUBLISH', 1200);
    if (alinan.length < 100 || alinan.length > 120) {
      throw new Error(`beklenen 100-120, gelen ${alinan.length}`);
    }
  });

  await sina('wss (TLS): plain WS ile ayni sekilde calisir, uctan uca', async () => {
    const p = await istemci(A.port, { tls: true });
    esit(await mqttBaglan(p, { kimlik: 'tls-p', kullanici: 'u1', parola: 'p1' }), 0, 'TLS rc');
    p.mqtt(yayinPaketi('chwi/p/tls-p', '{"ch":1}', 1, true, 21));
    await p.bekle((e) => e.t === 'PUBACK', 2000);
  });

  await sina('TLS sertifikasi yenilenince yeniden baslatmadan yuklenir; bozuk dosyada eskisi kalir, bagli istemci dusmez', async () => {
    const d2 = path.join(dizin, 'yenile');
    fs.mkdirSync(d2, { recursive: true });
    const c2 = path.join(d2, 'c.pem'); const k2 = path.join(d2, 'k.pem');
    const uret = (cn) => execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', k2,
      '-out', c2, '-days', '3', '-subj', `/CN=${cn}`], { stdio: 'ignore' });
    uret('ilk.test');
    const T = await sunucuKur({ cb: { legacy: true, user: 'u1', password: 'p1', tls: true, tlsCert: c2, tlsKey: k2 } }, 'T');
    const cn = () => new Promise((res, rej) => {
      const s = tls.connect({ host: '127.0.0.1', port: T.port, rejectUnauthorized: false }, () => {
        const ad = s.getPeerCertificate().subject.CN; s.destroy(); res(ad);
      });
      s.on('error', rej);
    });
    esit(await cn(), 'ilk.test', 'ilk sertifika');
    const bagli = await istemci(T.port, { tls: true });
    esit(await mqttBaglan(bagli, { kimlik: 'tls-kalici', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    esit(T.araci.tlsYenile(), false, 'degismeden yenilenmez');
    uret('ikinci.test');
    const ileri = new Date(Date.now() + 5000); fs.utimesSync(c2, ileri, ileri);
    esit(T.araci.tlsYenile(), true, 'yenilendi');
    esit(await cn(), 'ikinci.test', 'yeni sertifika');
    fs.writeFileSync(c2, 'bozuk');
    esit(T.araci.tlsYenile(), false, 'bozuk dosya');
    esit(await cn(), 'ikinci.test', 'eski sertifika kaldi');
    bagli.mqtt(yayinPaketi('chwi/p/tls-kalici', '{"ch":1}', 1, false, 31));
    await bagli.bekle((e) => e.t === 'PUBACK', 2000);
  });

  await sina('TLS sertifikasi acilista yoksa duz yol calisir; dosya gelince yeniden baslatmadan TLS acilir', async () => {
    const d3 = path.join(dizin, 'sonradan');
    fs.rmSync(d3, { recursive: true, force: true });
    fs.mkdirSync(d3, { recursive: true });
    const c3 = path.join(d3, 'c.pem'); const k3 = path.join(d3, 'k.pem');
    const U = await sunucuKur({ cb: { legacy: true, user: 'u1', password: 'p1', tls: true, tlsCert: c3, tlsKey: k3 } }, 'U');
    const duz = await istemci(U.port);
    esit(await mqttBaglan(duz, { kimlik: 'sonra-duz', kullanici: 'u1', parola: 'p1' }), 0, 'duz rc');
    esit(U.araci.tlsYenile(), false, 'dosya yokken');
    execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', k3,
      '-out', c3, '-days', '3', '-subj', '/CN=sonradan.test'], { stdio: 'ignore' });
    esit(U.araci.tlsYenile(), true, 'dosya gelince');
    const sifreli = await istemci(U.port, { tls: true });
    esit(await mqttBaglan(sifreli, { kimlik: 'sonra-tls', kullanici: 'u1', parola: 'p1' }), 0, 'TLS rc');
    duz.mqtt(yayinPaketi('chwi/p/sonra-duz', '{"ch":1}', 1, false, 41));
    await duz.bekle((e) => e.t === 'PUBACK', 2000);
  });

  await sina('cb.tls=true + listen.tls yedegi ile TLS acilir', async () => {
    const p = await istemci(C.port, { tls: true });
    esit(await mqttBaglan(p, { kimlik: 'lt-p', kullanici: 'dvcb', parola: 'dvcb-27MHz' }), 0, 'rc');
  });

  await sina('TLS sertifikasi yoksa TLS baglantisi kesilir, DVPX calisir', async () => {
    await new Promise((res, rej) => {
      const s = tls.connect({ host: '127.0.0.1', port: B.port, rejectUnauthorized: false });
      const t = setTimeout(() => rej(new Error('baglanti kesilmedi')), 3000);
      s.on('error', () => { clearTimeout(t); res(); });
      s.on('close', () => { clearTimeout(t); res(); });
      s.on('secureConnect', () => { clearTimeout(t); rej(new Error('TLS kabul edildi')); });
    });
    const yanit = await dvpxSatir(B.port, ['DVPX 1\n'], 0);
    esit(yanit, 'DVPX 1 OK test\n', 'DVPX yaniti');
  });

  await sina('uzaktan takma ad: abone istemciye n:<AD> gider, teslim bildirilir, ikinci kez gonderilmez', async () => {
    const bekleMs = (ms) => new Promise((r) => setTimeout(r, ms));
    const c = await istemci(A.port);
    esit(await mqttBaglan(c, { kimlik: 'chwi-rnhedef001', kullanici: 'u1', parola: 'p1' }), 0, 'rc');
    c.mqtt(abonePaketi(7, [['chwi/x/rnhedef001', 0]]));
    await c.bekle((e) => e.t === 'SUBACK', 2000);
    c.mqtt(yayinPaketi('chwi/p/rnhedef001', JSON.stringify({ name: 'KOTU AD', ch: 19, tx: false }), 0, false, 0));
    await bekleMs(60);
    const durtme = () => c.topla((e) => e.t === 'PUBLISH' && e.konu === 'chwi/x/rnhedef001', 200);
    A.araci.web.adTeslim.length = 0;
    A.araci.adDegistir([{ id: 'rnhedef001', nick: 'İYİ AD' }, { id: 'rnyok00001', nick: 'BAGLI DEGIL' }]);
    esit((await durtme()).map((e) => e.yuk).join(','), 'n:İYİ AD', 'n dürtmesi');
    esit(JSON.stringify(A.araci.web.adTeslim), JSON.stringify([{ id: 'rnhedef001', nick: 'İYİ AD' }]), 'teslim listesi (bagli olmayan beklemede)');
    A.araci.adDegistir([{ id: 'rnhedef001', nick: 'İYİ AD' }]);
    esit((await durtme()).length, 0, 'ikinci kez gonderilmez');
    esit(A.araci.web.adTeslim.length, 2, 'yine de onaylanir');
    esit(c.kapandi, false, 'istemci dusmedi');
    A.araci.web.adTeslim.length = 0;
    c.kapat();
  });


  /* ── Uygulama kimliği (yalnız Digi CB / Digi Voice) + eski sürüm geçişi ── */
  const ANAHTAR_DCB = 'dcb-test-anahtari-0123456789abcdef0123456789';
  const ANAHTAR_DV = 'dv-test-anahtari-0123456789abcdef0123456789ab';
  const imza = (anahtar, cid) => crypto.createHmac('sha256', anahtar).update(cid).digest('hex');
  const yeniKimlik = (app, iid, anahtar) => ({ kimlik: `digicbserver-${iid}`, kullanici: 'digicbserver',
    parola: `dcbs1.${app}.${imza(anahtar, `digicbserver-${iid}`)}` });
  const D = await sunucuKur({ cb: { legacy: true, appKeys: { dcb: ANAHTAR_DCB, dv: ANAHTAR_DV } } }, 'D');
  const E = await sunucuKur({ cb: { appKeys: { dcb: ANAHTAR_DCB, dv: ANAHTAR_DV }, legacyUntil: '2020-01-01T00:00:00Z' } }, 'E');
  const bekle = (ms) => new Promise((r) => setTimeout(r, ms));

  await sina('yeni kimlik: Digi CB ve Digi Voice imzasi kabul, uygulama etiketi tutulur', async () => {
    const a = await istemci(D.port);
    esit(await mqttBaglan(a, yeniKimlik('dcb', 'yenidcb0001', ANAHTAR_DCB)), 0, 'dcb rc');
    const b = await istemci(D.port);
    esit(await mqttBaglan(b, yeniKimlik('dv', 'yenidv00001', ANAHTAR_DV)), 0, 'dv rc');
    const uyg = Array.from(D.araci.istemciler).filter((c) => c.baglandi).map((c) => `${c.iid}:${c.app}`).sort().join(',');
    esit(uyg, 'yenidcb0001:dcb,yenidv00001:dv', 'uygulama etiketleri');
    a.kapat(); b.kapat();
  });

  await sina('yeni kimlik: yanlis imza / baska kurulumun imzasi / yanlis uygulama anahtari -> rc 4', async () => {
    const denemeler = [
      { kimlik: 'digicbserver-sahte00001', kullanici: 'digicbserver', parola: `dcbs1.dcb.${'a'.repeat(64)}` },
      { kimlik: 'digicbserver-sahte00002', kullanici: 'digicbserver', parola: `dcbs1.dcb.${imza(ANAHTAR_DCB, 'digicbserver-baskasi001')}` },
      { kimlik: 'digicbserver-sahte00003', kullanici: 'digicbserver', parola: `dcbs1.dv.${imza(ANAHTAR_DCB, 'digicbserver-sahte00003')}` },
      { kimlik: 'digicbserver-sahte00004', kullanici: 'dvcb', parola: `dcbs1.dcb.${imza(ANAHTAR_DCB, 'digicbserver-sahte00004')}` },
      { kimlik: 'chwi-sahte00005', kullanici: 'digicbserver', parola: `dcbs1.dcb.${imza(ANAHTAR_DCB, 'chwi-sahte00005')}` },
      { kimlik: 'baska-uygulama', kullanici: 'digicbserver', parola: `dcbs1.dcb.${imza(ANAHTAR_DCB, 'baska-uygulama')}` },
    ];
    for (const o of denemeler) {
      const c = await istemci(D.port);
      esit(await mqttBaglan(c, o), 4, `rc (${o.kimlik})`);
      await c.bekle((e) => e.t === 'CLOSE', 2000);
    }
  });

  await sina('anahtar tanimli degilse yeni kimlik reddedilir ve uyarilir', async () => {
    const c = await istemci(B.port);
    esit(await mqttBaglan(c, yeniKimlik('dcb', 'anahtarsiz01', ANAHTAR_DCB)), 4, 'rc');
    if (!B.log.kayit.warn.some((m) => m.includes('uygulama anahtari eksik'))) { throw new Error('baslangic uyarisi yok'); }
  });

  await sina('eski surum yeni kimlik onekini kullanamaz -> rc 2', async () => {
    const c = await istemci(D.port);
    esit(await mqttBaglan(c, { kimlik: 'digicbserver-eskitaklit1', kullanici: 'dvcb', parola: 'dvcb-27MHz' }), 2, 'rc');
  });

  await sina('kopru: eski surum ile yeni surum birbirini duyar (presence, ses, tutulan)', async () => {
    const eski = await istemci(D.port);
    esit(await mqttBaglan(eski, { kimlik: 'chwi-kopruesk01', kullanici: 'dvcb', parola: 'dvcb-27MHz' }), 0, 'eski rc');
    const yeni = await istemci(D.port);
    esit(await mqttBaglan(yeni, yeniKimlik('dcb', 'kopruyen01', ANAHTAR_DCB)), 0, 'yeni rc');
    yeni.mqtt(abonePaketi(1, [['digicbserver/p/+', 1], ['digicbserver/a/21/+', 0]]));
    esit((await yeni.bekle((e) => e.t === 'SUBACK', 2000)).kodlar.join(','), '1,0', 'yeni suback');
    eski.mqtt(abonePaketi(1, [['chwi/p/+', 1], ['chwi/a/21/+', 0], ['digicbserver/p/+', 0]]));
    esit((await eski.bekle((e) => e.t === 'SUBACK', 2000)).kodlar.join(','), '1,0,128', 'eski suback (yeni onek reddedilir)');
    eski.mqtt(yayinPaketi('chwi/p/kopruesk01', JSON.stringify({ ch: 21, name: 'ESKI', tx: false }), 1, true, 5));
    const p1 = await yeni.bekle((e) => e.t === 'PUBLISH' && e.konu === 'digicbserver/p/kopruesk01', 2000);
    esit(JSON.parse(p1.yuk).name, 'ESKI', 'eski presence yeniye');
    yeni.mqtt(yayinPaketi('digicbserver/a/21/kopruyen01', 'SES-YENI', 0, false, 0));
    await eski.bekle((e) => e.t === 'PUBLISH' && e.konu === 'chwi/a/21/kopruyen01' && e.yuk === 'SES-YENI', 2000);
    await bekle(700);   // kanal kilidi boşalsın
    eski.mqtt(yayinPaketi('chwi/a/21/kopruesk01', 'SES-ESKI', 0, false, 0));
    await yeni.bekle((e) => e.t === 'PUBLISH' && e.konu === 'digicbserver/a/21/kopruesk01' && e.yuk === 'SES-ESKI', 2000);
    yeni.mqtt(yayinPaketi('digicbserver/p/kopruyen01', JSON.stringify({ ch: 21, name: 'YENI', tx: false }), 1, true, 6));
    await eski.bekle((e) => e.t === 'PUBLISH' && e.konu === 'chwi/p/kopruyen01', 2000);
    // Geç abone: tutulanlar kendi öneklerinde gelir
    const gecYeni = await istemci(D.port);
    esit(await mqttBaglan(gecYeni, yeniKimlik('dv', 'kopruge01', ANAHTAR_DV)), 0, 'gec yeni rc');
    gecYeni.mqtt(abonePaketi(2, [['digicbserver/p/+', 0]]));
    const t1 = await gecYeni.topla((e) => e.t === 'PUBLISH', 400);
    esit(t1.map((e) => e.konu).filter((k) => k.includes('kopru')).sort().join(','),
      'digicbserver/p/kopruesk01,digicbserver/p/kopruyen01', 'gec yeni tutulanlar');
    const gecEski = await istemci(D.port);
    esit(await mqttBaglan(gecEski, { kimlik: 'chwi-koprugeske', kullanici: 'dvcb', parola: 'dvcb-27MHz' }), 0, 'gec eski rc');
    gecEski.mqtt(abonePaketi(2, [['chwi/p/+', 0]]));
    const t2 = await gecEski.topla((e) => e.t === 'PUBLISH', 400);
    esit(t2.map((e) => e.konu).filter((k) => k.includes('kopru')).sort().join(','),
      'chwi/p/kopruesk01,chwi/p/kopruyen01', 'gec eski tutulanlar');
    // Yeni sürüm eski önekle yayın yapamaz
    yeni.mqtt(yayinPaketi('chwi/a/21/kopruyen01', 'YASAK', 0, false, 0));
    esit((await eski.topla((e) => e.t === 'PUBLISH' && e.yuk === 'YASAK', 300)).length, 0, 'yeni surum eski onekle yayinlayamaz');
    for (const c of [eski, yeni, gecYeni, gecEski]) { c.kapat(); }
  });

  await sina('kopru: vasiyet eski onekten ice cevrilir, yeniye ulasir', async () => {
    const yeni = await istemci(D.port);
    esit(await mqttBaglan(yeni, yeniKimlik('dcb', 'vasiyetyen1', ANAHTAR_DCB)), 0, 'rc');
    yeni.mqtt(abonePaketi(1, [['digicbserver/p/+', 0]]));
    await yeni.bekle((e) => e.t === 'SUBACK', 2000);
    const eski = await istemci(D.port);
    esit(await mqttBaglan(eski, { kimlik: 'chwi-vasiyetesk', kullanici: 'dvcb', parola: 'dvcb-27MHz', surev: 30,
      vasiyet: { konu: 'chwi/p/vasiyetesk', yuk: Buffer.alloc(0), qos: 1, tut: true } }), 0, 'eski rc');
    await bekle(50);
    eski.kapat();
    await yeni.bekle((e) => e.t === 'PUBLISH' && e.konu === 'digicbserver/p/vasiyetesk' && e.yuk === '', 2000);
    yeni.kapat();
  });

  await sina('yonetici dürtmesi eski surum hedefe eski onekle ulasir (kimlik ayni kurulum)', async () => {
    const eski = await istemci(D.port);
    esit(await mqttBaglan(eski, { kimlik: 'chwi-durtesk001', kullanici: 'dvcb', parola: 'dvcb-27MHz' }), 0, 'rc');
    eski.mqtt(abonePaketi(1, [['chwi/x/durtesk001', 0]]));
    await eski.bekle((e) => e.t === 'SUBACK', 2000);
    const h = Array.from(D.araci.istemciler).find((c) => c.iid === 'durtesk001');
    esit(h.kimlik, 'digicbserver-durtesk001', 'ic kimlik');
    esit(D.araci.durt(h, 'm'), true, 'durt');
    await eski.bekle((e) => e.t === 'PUBLISH' && e.konu === 'chwi/x/durtesk001' && e.yuk === 'm', 2000);
    eski.kapat();
  });

  await sina('gecis bitti: eski surum rc 5, yeni surum baglanir', async () => {
    const eski = await istemci(E.port);
    esit(await mqttBaglan(eski, { kimlik: 'chwi-gecisbitt1', kullanici: 'dvcb', parola: 'dvcb-27MHz' }), 5, 'eski rc');
    const yeni = await istemci(E.port);
    esit(await mqttBaglan(yeni, yeniKimlik('dcb', 'gecisyeni1', ANAHTAR_DCB)), 0, 'yeni rc');
    yeni.kapat();
  });

  await sina('gecis suresi dolunca bagli eski surum dusurulur, yeni kalir', async () => {
    const F = await sunucuKur({ cb: { appKeys: { dcb: ANAHTAR_DCB, dv: ANAHTAR_DV },
      legacyUntil: new Date(Date.now() + 1200).toISOString() } }, 'F');
    const eski = await istemci(F.port);
    esit(await mqttBaglan(eski, { kimlik: 'chwi-surdolan01', kullanici: 'dvcb', parola: 'dvcb-27MHz' }), 0, 'eski rc');
    const yeni = await istemci(F.port);
    esit(await mqttBaglan(yeni, yeniKimlik('dv', 'surkalan01', ANAHTAR_DV)), 0, 'yeni rc');
    await eski.bekle((e) => e.t === 'CLOSE', 4000);
    esit(yeni.kapandi, false, 'yeni bagli');
    yeni.kapat();
  });

  await sina('acil anons: konusanin ustune basar, kimse anonsun ustune basamaz, AFAD adi korunur', async () => {
    const ANAHTAR_ANONS = 'anons-test-anahtari-0123456789abcdef01234567';
    const G = await sunucuKur({ cb: { legacy: true, appKeys: { dcb: ANAHTAR_DCB, dv: ANAHTAR_DV, anons: ANAHTAR_ANONS } } }, 'G');
    const dinleyici = await istemci(G.port);
    esit(await mqttBaglan(dinleyici, yeniKimlik('dcb', 'anonsdinle1', ANAHTAR_DCB)), 0, 'dinleyici rc');
    dinleyici.mqtt(abonePaketi(5, [['digicbserver/a/9/+', 0]]));
    await dinleyici.bekle((e) => e.t === 'SUBACK', 2000);
    const konusan = await istemci(G.port);
    esit(await mqttBaglan(konusan, yeniKimlik('dcb', 'anonskonus1', ANAHTAR_DCB)), 0, 'konusan rc');
    const anons = await istemci(G.port);
    esit(await mqttBaglan(anons, yeniKimlik('anons', 'afadanons01', ANAHTAR_ANONS)), 0, 'anons rc');
    const ses = (e) => e.t === 'PUBLISH' && e.konu.startsWith('digicbserver/a/9/');

    konusan.mqtt(yayinPaketi('digicbserver/a/9/anonskonus1', 'k-1', 0, false, 0));
    await bekle(40);
    anons.mqtt(yayinPaketi('digicbserver/a/9/afadanons01', 'deprem-1', 0, false, 0));
    await bekle(40);
    konusan.mqtt(yayinPaketi('digicbserver/a/9/anonskonus1', 'k-2', 0, false, 0));
    anons.mqtt(yayinPaketi('digicbserver/a/9/afadanons01', 'deprem-2', 0, false, 0));
    const gelen = (await dinleyici.topla(ses, 300)).map((e) => e.yuk);
    esit(gelen.join(','), 'k-1,deprem-1,deprem-2', 'anons onceligi');

    // Başka biri "AFAD" (ya da Türkçe harfli benzeri) adıyla görünemez.
    const taklit = await istemci(G.port);
    esit(await mqttBaglan(taklit, yeniKimlik('dv', 'afadtaklit1', ANAHTAR_DV)), 0, 'taklit rc');
    taklit.mqtt(yayinPaketi('digicbserver/p/afadtaklit1', JSON.stringify({ name: 'Afad', ch: 9, tx: false }), 0, false, 0));
    await taklit.bekle((e) => e.t === 'CLOSE', 3000);
  });

  await sina('kanal kisitlamasi: TX/RX kapali kanal+mod, yonetici muaf, AFAD secenegi, k/2 listesi', async () => {
    const ANAHTAR_ANONS = 'anons-test-anahtari-0123456789abcdef01234567';
    const H = await sunucuKur({ cb: { appKeys: { dcb: ANAHTAR_DCB, dv: ANAHTAR_DV, anons: ANAHTAR_ANONS } } }, 'H');
    const anahtar = 'ef'.repeat(32);
    const yon = { ok: true, protected: ['ULAK'], admins: [{ h: crypto.createHash('sha256').update(anahtar).digest('hex'), nick: 'ULAK', id: 'kisitadmin1' }] };
    H.araci.esitUygula(yon);
    const baglan = async (app, iid, key, ek) => {
      const c = await istemci(H.port);
      const k = yeniKimlik(app, iid, key);
      esit(await mqttBaglan(c, ek ? { ...k, parola: `${k.parola}|${ek}` } : k), 0, `rc ${iid}`);
      return c;
    };
    const abone = async (c, iid) => {
      c.mqtt(abonePaketi(5, [['digicbserver/a/19/+', 0], ['digicbserver/a/9/+', 0], [`digicbserver/x/${iid}`, 0], ['digicbserver/k/2', 0]]));
      await c.bekle((e) => e.t === 'SUBACK', 2000);
    };
    const kul = await baglan('dcb', 'kisitkul001', ANAHTAR_DCB);
    const dv = await baglan('dv', 'kisitdv0001', ANAHTAR_DV);
    const adm = await baglan('dcb', 'kisitadmin1', ANAHTAR_DCB, anahtar);
    const anons = await baglan('anons', 'afadkisit01', ANAHTAR_ANONS);
    const liste = (e) => e.t === 'PUBLISH' && e.konu === 'digicbserver/k/2';
    const ses = (e) => e.t === 'PUBLISH' && e.konu.startsWith('digicbserver/a/');
    const durtme = (e) => e.t === 'PUBLISH' && e.konu.startsWith('digicbserver/x/');
    const bekleMs = (ms) => new Promise((r) => setTimeout(r, ms));
    // Paket: [tip, mod, …]; mod 0 = FM, 1 = AM
    const pk = (mod, ad) => Buffer.concat([Buffer.from([1, mod]), Buffer.from(ad)]);
    const adlar = (l) => l.map((e) => e.yuk.slice(2)).join(',');
    await abone(kul, 'kisitkul001');
    esit((await kul.bekle(liste, 2000)).yuk, '{"l":[]}', 'abonelikte bos liste');
    await abone(dv, 'kisitdv0001');
    await dv.bekle(liste, 2000);
    await abone(adm, 'kisitadmin1');
    adm.mqtt(yayinPaketi('digicbserver/p/kisitadmin1', JSON.stringify({ name: 'ULAK', ch: 19, tx: false }), 0, false, 0));
    await bekleMs(80);

    // 1) Kanal 19 FM TX'e kapalı: kullanıcının FM sesi atılır + 'u' dürtmesi; AM geçer; yönetici FM'de konuşur.
    H.araci.esitUygula({ ...yon, chlocks: [[19, 0, 1], [9, 0, 1], [9, 1, 5], [1000, 0, 1], [5, 7, 1], [6, 0, 4]] });
    esit((await dv.bekle(liste, 2000)).yuk, '{"l":[[9,0,1],[9,1,5],[19,0,1]]}', 'liste dagitildi (gecersizler atildi)');
    kul.mqtt(yayinPaketi('digicbserver/a/19/kisitkul001', pk(0, 'fm-yasak'), 0, false, 0));
    esit((await kul.bekle(durtme, 2000)).yuk, 'u', 'TX kapali: mandal dusurme durtmesi');
    await bekleMs(700);
    kul.mqtt(yayinPaketi('digicbserver/a/19/kisitkul001', pk(1, 'am-serbest'), 0, false, 0));
    esit(adlar(await dv.topla(ses, 300)), 'am-serbest', 'yalniz kapali mod atilir');
    await bekleMs(700);
    adm.mqtt(yayinPaketi('digicbserver/a/19/kisitadmin1', pk(0, 'yonetici-fm'), 0, false, 0));
    esit(adlar(await dv.topla(ses, 300)), 'yonetici-fm', 'yonetici TX kapali kanalda konusur');
    // 2) AFAD: kanal 9 FM (muaf değil) atılır, kanal 9 AM (muaf) geçer.
    await bekleMs(700);
    anons.mqtt(yayinPaketi('digicbserver/a/9/afadkisit01', pk(0, 'afad-yasak'), 0, false, 0));
    anons.mqtt(yayinPaketi('digicbserver/a/9/afadkisit01', pk(1, 'afad-serbest'), 0, false, 0));
    esit(adlar(await dv.topla(ses, 300)), 'afad-serbest', 'AFAD secenegi');
    // 3) Kanal 19 FM RX'e kapalı: kullanıcı konuşur, yalnız yönetici duyar. AFAD muafsa herkes duyar.
    H.araci.esitUygula({ ...yon, chlocks: [[19, 0, 2], [9, 0, 6]] });
    await dv.bekle(liste, 2000);
    await bekleMs(700);
    kul.mqtt(yayinPaketi('digicbserver/a/19/kisitkul001', pk(0, 'rx-kapali'), 0, false, 0));
    const [dvG, admG] = await Promise.all([dv.topla(ses, 300), adm.topla(ses, 300)]);
    esit(adlar(dvG), '', 'RX kapali: kullanici duymaz');
    esit(adlar(admG).split(',').pop(), 'rx-kapali', 'RX kapali: yonetici duyar');
    anons.mqtt(yayinPaketi('digicbserver/a/9/afadkisit01', pk(0, 'afad-rx'), 0, false, 0));
    esit(adlar(await dv.topla(ses, 300)), 'afad-rx', 'RX kapali + AFAD muaf: herkes duyar');
    // 4) Eski web (alan yok) listeyi korur; boş liste kaldırır.
    H.araci.esitUygula({ ...yon });
    esit(H.araci.web.kisit.size, 2, 'alan yoksa liste korunur');
    H.araci.esitUygula({ ...yon, chlocks: [] });
    esit((await dv.bekle(liste, 2000)).yuk, '{"l":[]}', 'kaldirildi');
    await bekleMs(700);
    kul.mqtt(yayinPaketi('digicbserver/a/19/kisitkul001', pk(0, 'serbest'), 0, false, 0));
    esit(adlar(await dv.topla(ses, 300)), 'serbest', 'kaldirilinca ses gecer');
    // 5) Açık kanallar (web "chopen"): AM 19 kapalı, AM 41 açık. Kapalı kanalda ses geçmez, yönetici konuşur; liste "k" ile gider,
    //    FM dışı 41-80 "l"ye yazılmaz; bozuk liste yok sayılır.
    const v = (n) => '1'.repeat(n) + '0'.repeat(80 - n);
    const am = `${'1'.repeat(18)}0${'1'.repeat(21)}1${'0'.repeat(39)}`;
    H.araci.esitUygula({ ...yon, chlocks: [], chopen: [v(80), am, v(40), v(40), v(40)] });
    const y5 = JSON.parse((await dv.bekle(liste, 2000)).yuk);
    esit(JSON.stringify(y5.l), '[[19,1,3]]', 'kapali kanal l listesinde (yalniz 1-40)');
    esit(y5.k[1], am, 'acik kanallar k ile gider');
    await bekleMs(700);
    kul.mqtt(yayinPaketi('digicbserver/a/19/kisitkul001', pk(1, 'am-kapali'), 0, false, 0));
    esit(adlar(await dv.topla(ses, 300)), '', 'kapali kanalda ses gecmez');
    esit(H.araci.web.kisit.has(41 * 8 + 1), false, 'AM 41 acik');
    esit(H.araci.web.kisit.has(42 * 8 + 1), true, 'AM 42 kapali');
    // 6) Kanal ekleme / silme: FM 81-150 eklendi, AM 19 silindi, FM 151 yok. Silinende yönetici de konuşamaz.
    const am2 = `${'1'.repeat(18)}2${'1'.repeat(21)}`;
    H.araci.esitUygula({ ...yon, chlocks: [[120, 0, 1], [30, 0, 1]], chopen: ['1'.repeat(150), am2, v(40), v(40), v(40)] });
    const y6 = JSON.parse((await dv.bekle(liste, 2000)).yuk);
    esit(y6.k[0].length, 150, 'eklenen kanallar k ile gider');
    esit(JSON.stringify(y6.l), '[[19,1,3],[30,0,1],[120,0,1]]', 'l: silinen AM 19 + kisitlar (AM 41+ yazilmaz)');
    esit(H.araci.kisitBak(150, 0), undefined, 'FM 150 var');
    esit(H.araci.kisitBak(151, 0) & 3, 3, 'FM 151 yok');
    esit(H.araci.kisitBak(999, 2) & 3, 3, 'USB 999 yok');
    await bekleMs(700);
    adm.mqtt(yayinPaketi('digicbserver/a/19/kisitadmin1', pk(1, 'am-silinmis'), 0, false, 0));
    esit(adlar(await dv.topla(ses, 300)), '', 'silinen kanalda yoneticinin sesi de gecmez');
    H.araci.esitUygula({ ...yon, chlocks: [], chopen: ['1'] });
    esit((await dv.bekle(liste, 2000)).yuk, '{"l":[]}', 'bozuk liste yok sayilir');
  });

  await sina('yonetim kanali: yalniz yonetici + moderator; normal kullanici ne gorur ne duyar; cagri, geldi / redetti, ceviri metni, yetki kalkinca cikis', async () => {
    const M = await sunucuKur({ cb: { appKeys: { dcb: ANAHTAR_DCB, dv: ANAHTAR_DV } } }, 'M');
    const ozet = (x) => crypto.createHash('sha256').update(x).digest('hex');
    const [K1, K2, K3, K4, K5] = ['a1', 'b2', 'c3', 'd4', 'e5'].map((x) => x.repeat(32));
    const mods = [{ h: ozet(K3), nick: 'KARTAL', id: 'ykmod00001', p: [], s: [[19, 0]] }, { h: ozet(K4), nick: 'HANS', id: 'ykmod00002', p: [] }];
    const temel = { ok: true, protected: ['ULAK', 'GIZLI'], mod_protected: ['KARTAL', 'HANS'], mods,
      admins: [{ h: ozet(K1), nick: 'ULAK', id: 'ykadm00001' }, { h: ozet(K2), nick: 'GIZLI', id: 'ykadm00002' }] };
    M.araci.esitUygula(temel);
    const YK = 'digicb-yonetim';
    const pub = (e) => e.t === 'PUBLISH';
    const bekleMs = (ms) => new Promise((r) => setTimeout(r, ms));
    const baglan = async (iid, ad, ek, o) => {
      const c = await istemci(M.port);
      const k = yeniKimlik((o && o.app) || 'dcb', iid, (o && o.app) === 'dv' ? ANAHTAR_DV : ANAHTAR_DCB);
      esit(await mqttBaglan(c, ek ? { ...k, parola: `${k.parola}|${ek}` } : k), 0, `rc ${iid}`);
      c.oz = (t) => c.mqtt(yayinPaketi(`digicbserver/oz/${YK}`, JSON.stringify({ t }), 0, false, 0));
      c.gir = () => c.mqtt(abonePaketi(6, [[`digicbserver/a/o${YK}/+`, 0], [`digicbserver/q/${YK}/+`, 1], [`digicbserver/t/o${YK}/+`, 0]]));
      c.var = (h) => c.mqtt(yayinPaketi(`digicbserver/q/${YK}/${iid}`, JSON.stringify({ name: ad, ch: 1, md: 0, tx: false, hid: !!h }), 0, true, 0));
      c.ses = () => c.mqtt(yayinPaketi(`digicbserver/a/o${YK}/${iid}`, Buffer.from([1, 0, 1, 2, 3, 4]), 0, false, 0));
      c.metin = (x) => c.mqtt(yayinPaketi(`digicbserver/t/o${YK}/${iid}`, JSON.stringify({ v: 1, l: 'es', md: 0, x }), 0, false, 0));
      c.al = async (ms) => (await c.topla(pub, ms || 120)).map((e) => { const s = e.konu.split('/');
        if (s[1] !== 'oz') { return `${s[1]}:${s[3]}`; } const j = JSON.parse(e.yuk); return [j.t, j.ad, j.n, j.v].filter((v) => v !== undefined && v !== '').join(' '); }).sort().join(',');
      c.mqtt(abonePaketi(5, [[`digicbserver/oz/${iid}`, 0]]));
      await c.bekle((e) => e.t === 'SUBACK', 2000);
      c.mqtt(yayinPaketi(`digicbserver/p/${iid}`, JSON.stringify({ name: ad, ch: 19, md: 0, tx: false, hid: !!(o && o.gizli) }), 0, true, 0));
      return c;
    };
    const u = await baglan('ykadm00001', 'ULAK', K1);
    const g = await baglan('ykadm00002', 'GIZLI', K2, { gizli: true });
    const k = await baglan('ykmod00001', 'KARTAL', K3);
    const h = await baglan('ykmod00002', 'HANS', K4, { app: 'dv' });
    const n = await baglan('yknormal01', 'ALI');
    n.mqtt(abonePaketi(7, [['digicbserver/#', 0]])); n.gir();
    await bekleMs(80); await n.topla(pub, 60);
    // Yetki: normal kullanıcıya hiçbir yanıt yok
    for (const c of [u, g, k, h, n]) { c.oz('hazir'); }
    esit((await Promise.all([u, g, k, h, n].map((c) => c.al()))).join('|'), 'yetki 0 1|yetki 0 1|yetki 0 1|yetki 0 1|', 'yetki yaniti');
    n.oz('katil'); n.oz('cagir'); n.var(); n.ses(); n.metin('x');
    esit((await Promise.all([u, k, n].map((c) => c.al()))).join('|'), '||', 'yetkisiz katilamaz, cagiramaz, yanit almaz');
    // Üye olmayan yetkili de duymaz / yayınlayamaz
    k.gir(); k.oz('cagir'); k.ses();
    u.oz('katil'); u.gir(); u.var();
    esit((await Promise.all([u, k, n].map((c) => c.al()))).join('|'), 'durum 1,katildi,q:ykadm00001|durum 1|', 'giris; uye olmayan oda konusunu almaz');
    await Promise.all([g, h].map((c) => c.topla(pub, 40)));
    // Çağrı: gizli yönetici de çağrılır; ikinci çağrı bekletilir
    u.oz('cagir');
    esit((await Promise.all([u, g, k, h, n].map((c) => c.al()))).join('|'), 'cagrildi 3|cagri ULAK|cagri ULAK|cagri ULAK|', 'cagri');
    u.oz('cagir'); const bk = JSON.parse((await u.bekle(pub, 1000)).yuk); esit(`${bk.t} ${bk.s > 55 && bk.s <= 60}`, 'bekle true', 'cagri araligi');
    h.oz('red'); h.oz('red'); esit(await u.al(), 'redetti HANS', 'redetti bir kez');
    k.oz('katil'); k.gir(); k.var();
    esit(await u.al(), 'durum 2,geldi KARTAL,q:ykmod00001', 'geldi');
    await Promise.all([k, h, g, n].map((c) => c.topla(pub, 60)));
    // Gizli yönetici girer: moderatör sayıdan anlamaz, yönetici görür
    g.oz('katil'); g.gir(); g.var(true);
    const [su, sk2, sh] = await Promise.all([u.al(), k.al(), h.al()]);
    esit(`${su}|${sk2}|${sh}`, 'durum 3,geldi GIZLI,q:ykadm00002|durum 2,q:ykadm00002|durum 2', 'gizli yonetici sayisi');
    await g.topla(pub, 40);
    // Ses + çeviri metni yalnız üyelere; normal kanal aynı anda serbest
    k.ses(); k.metin('hola'); k.metin('iki');
    n.mqtt(yayinPaketi('digicbserver/a/19/yknormal01', Buffer.from([1, 0, 1, 2, 3, 4]), 0, false, 0));
    const r = await Promise.all([u, g, h, n].map((c) => c.al(200)));
    esit(r.join('|'), 'a:ykmod00001,t:ykmod00001|a:ykmod00001,t:ykmod00001||a:yknormal01', 'ses ve metin yalniz uyelere');
    u.ses(); esit((await k.topla((e) => pub(e) && e.konu.startsWith(`digicbserver/a/o${YK}/`), 120)).filter((e) => e.konu.endsWith('ykadm00001')).length, 0, 'oda mesgulken ikinci ses gecmez');
    // Sonradan bağlanan yetkili süren çağrıyı görür; ayrılmış kimlik kullanılamaz
    const k5 = { ...temel, mods: [...mods, { h: ozet(K5), nick: 'NEU', id: 'ykmod00003', p: [] }], mod_protected: ['KARTAL', 'HANS', 'NEU'] };
    const y = await baglan('ykmod00003', 'BASKA', K5); y.oz('hazir'); esit(await y.al(), '', 'web yetkisi gelmeden yanit yok');
    M.araci.esitUygula(k5); esit(await y.al(), 'cagri ULAK,yetki 2 1', 'yetki sonradan gelince');
    const s = await istemci(M.port); esit(await mqttBaglan(s, yeniKimlik('dcb', YK, ANAHTAR_DCB)), 2, 'ayrilmis kimlik');
    // Yetki kalkınca hemen çıkar
    await Promise.all([k, u, g].map((c) => c.topla(pub, 60)));
    M.araci.esitUygula({ ...k5, mods: k5.mods.slice(1), mod_protected: ['HANS', 'NEU'] });
    esit(await k.al(), 'kapandi,q:ykmod00001,yetki 0 0'.replace('q:ykmod00001,', ''), 'yetkisi kalkan cikar');
    u.ses(); esit(await k.al(), '', 'yetkisi kalkan duymaz');
    // Kopunca üyelik biter
    await u.topla(pub, 60); g.soket ? g.soket.destroy() : g.kapat && g.kapat();
    esit(await u.al(200), 'durum 1,q:ykadm00002', 'kopan uye dusulur');
    esit([...M.araci.tutulan.keys()].filter((x) => x.includes(`/q/${YK}/`)).join(), `digicbserver/q/${YK}/ykadm00001`, 'sakli presence temizlenir');
  });

  await sina('canli ceviri metni (t/): yalniz sesi iletilen, kendi kimligiyle, yayin basina bir; susturma, engel, TX/RX kisiti; saklanmaz', async () => {
    const M = await sunucuKur({ cb: { appKeys: { dcb: ANAHTAR_DCB, dv: ANAHTAR_DV } } }, 'M');
    const anahtar = 'ab'.repeat(32);
    const temel = { ok: true, protected: ['ULAK'], admins: [{ h: crypto.createHash('sha256').update(anahtar).digest('hex'), nick: 'ULAK', id: 'metinadm001' }] };
    M.araci.esitUygula(temel);
    const bekleMs = (ms) => new Promise((r) => setTimeout(r, ms));
    const metin = (e) => e.t === 'PUBLISH' && e.konu.startsWith('digicbserver/t/');
    const baglan = async (iid, ad, ek) => {
      const c = await istemci(M.port);
      const k = yeniKimlik('dcb', iid, ANAHTAR_DCB);
      esit(await mqttBaglan(c, ek ? { ...k, parola: `${k.parola}|${ek}` } : k), 0, `rc ${iid}`);
      c.mqtt(abonePaketi(5, [['digicbserver/a/19/+', 0], ['digicbserver/t/19/+', 0]]));
      await c.bekle((e) => e.t === 'SUBACK', 2000);
      c.mqtt(yayinPaketi(`digicbserver/p/${iid}`, JSON.stringify({ name: ad, ch: 19, md: 0, tx: false }), 0, false, 0));
      c.ses = (md) => c.mqtt(yayinPaketi(`digicbserver/a/19/${iid}`, Buffer.from([1, md || 0, 1, 2, 3, 4]), 0, false, 0));
      c.metin = (x, o) => c.mqtt(yayinPaketi(`digicbserver/t/${(o && o.ch) || 19}/${(o && o.id) || iid}`,
        (o && o.ham) || JSON.stringify({ v: 1, l: 'tr', md: 0, x, ...((o && o.j) || {}) }), 0, (o && o.tut) || false, 0));
      return c;
    };
    const a = await baglan('metinkul001', 'ALI');
    const b = await baglan('metinkul002', 'VELI');
    const adm = await baglan('metinadm001', 'ULAK', anahtar);
    const gelen = async (c, ms) => (await c.topla(metin, ms || 200)).map((e) => JSON.parse(e.yuk).x).join(',');
    await bekleMs(60);
    a.metin('sessiz'); esit(await gelen(b), '', 'konusmayanin metni atilir');
    a.ses();
    a.metin('mod', { j: { md: 1 } }); a.metin('kanal', { ch: 20 }); a.metin('sahte', { id: 'metinkul002' });
    a.metin('', {}); a.metin('x'.repeat(601)); a.metin('dil', { j: { l: 'tr<b>' } }); a.metin('', { ham: 'bozuk{' }); a.metin('', { ham: '[1]' });
    a.metin('', { ham: JSON.stringify({ v: 1, l: 'tr', md: 0, x: 'b', d: 'y'.repeat(5000) }) });
    esit(await gelen(b), '', 'gecersiz metinler atilir');
    a.metin('merhaba', { tut: true }); a.metin('ikinci');
    esit(await gelen(b), 'merhaba', 'yayin basina bir metin');
    const gec = await istemci(M.port);
    esit(await mqttBaglan(gec, yeniKimlik('dcb', 'metinkul003', ANAHTAR_DCB)), 0, 'rc gec');
    gec.mqtt(abonePaketi(5, [['digicbserver/t/19/+', 0]]));
    esit(await gelen(gec), '', 'metin saklanmaz');
    // Yeni yayın → yeni metin
    await bekleMs(1600); a.ses(); a.metin('yeni'); esit(await gelen(b), 'yeni', 'yeni yayinda yeni metin');
    // Kanal meşgulken iletilmeyen sesin metni de iletilmez
    await bekleMs(1600); await a.topla(metin, 20); a.ses(); b.ses(); b.metin('mesgul'); esit(await gelen(a), '', 'kilide takilan yayinin metni atilir');
    // RX kapalı: yalnız yönetici alır
    await bekleMs(1600); M.araci.esitUygula({ ...temel, chlocks: [[19, 0, 2]] });
    await adm.topla(metin, 20);
    a.ses(); a.metin('rx'); const [rb, ra] = await Promise.all([gelen(b), gelen(adm)]);
    esit(`${rb}|${ra}`, '|rx', 'RX kapali: yalniz yonetici');
    // TX kapalı: konuştuktan sonra kapanırsa metin de gitmez
    await bekleMs(1600); M.araci.esitUygula({ ...temel, chlocks: [] }); a.ses(); await bekleMs(40);
    M.araci.esitUygula({ ...temel, chlocks: [[19, 0, 1]] }); a.metin('tx'); esit(await gelen(b), '', 'TX kapali');
    // Kanaldan engelli dinleyici almaz, engelli konuşanın metni gitmez
    await bekleMs(1600); M.araci.esitUygula({ ...temel, chlocks: [], chbans: { metinkul002: [[19, 0, 2, 0]] } });
    await adm.topla(metin, 20);
    a.ses(); a.metin('engel'); const [eb, ea] = await Promise.all([gelen(b), gelen(adm)]);
    esit(`${eb}|${ea}`, '|engel', 'kanaldan engelli metni almaz');
    // Susturulan
    await bekleMs(1600); M.araci.esitUygula({ ...temel, chbans: {} }); a.ses(); await bekleMs(40);
    M.araci.esitUygula({ ...temel, chbans: {}, mutes: { metinkul001: 0 } }); a.metin('sus');
    esit(await gelen(b), '', 'susturulanin metni atilir');
  });

  await sina('kanal moderatoru + kanal engeli: yalniz kendi kanal+modunda; engelli duymaz/konusamaz, baska kanalda serbest; susturma sessiz; ustune konus kaydi', async () => {
    const K = await sunucuKur({ cb: { appKeys: { dcb: ANAHTAR_DCB, dv: ANAHTAR_DV } } }, 'K');
    const modAnahtar = 'c4'.repeat(32);
    const temel = { ok: true, protected: ['ULAK'], mod_protected: ['KARTAL'], mods: [{ h: crypto.createHash('sha256').update(modAnahtar).digest('hex'),
      nick: 'KARTAL', id: 'kmmoder0001', p: ['unlatch', 'message', 'talkover'], s: [[17, 0]] }] };
    K.araci.esitUygula(temel);
    const bekleMs = (ms) => new Promise((r) => setTimeout(r, ms));
    const baglan = async (app, iid, key, ad, ek) => {
      const c = await istemci(K.port);
      const k = yeniKimlik(app, iid, key);
      esit(await mqttBaglan(c, ek ? { ...k, parola: `${k.parola}|${ek}` } : k), 0, `rc ${iid}`);
      c.mqtt(abonePaketi(5, [['digicbserver/a/+/+', 0], [`digicbserver/x/${iid}`, 0], ['digicbserver/k/2', 0]]));
      await c.bekle((e) => e.t === 'SUBACK', 2000);
      await c.bekle(liste, 2000);
      c.yer = (ch, md, ek2) => c.mqtt(yayinPaketi(`digicbserver/p/${iid}`, JSON.stringify({ name: ad, ch, md, tx: false, ...ek2 }), 0, false, 0));
      c.ses = (ch, md, m) => c.mqtt(yayinPaketi(`digicbserver/a/${ch}/${iid}`, Buffer.concat([Buffer.from([1, md]), Buffer.from(m)]), 0, false, 0));
      return c;
    };
    const liste = (e) => e.t === 'PUBLISH' && e.konu === 'digicbserver/k/2';
    const sesler = (e) => e.t === 'PUBLISH' && e.konu.startsWith('digicbserver/a/');
    const durtme = (e) => e.t === 'PUBLISH' && e.konu.startsWith('digicbserver/x/');
    const duyulan = async (c) => (await c.topla(sesler, 250)).map((e) => e.yuk.slice(2)).join(',');
    const a = await baglan('dcb', 'kmkulla0001', ANAHTAR_DCB, 'ALI');
    const b = await baglan('dv', 'kmkulla0002', ANAHTAR_DV, 'VELI');
    const m = await baglan('dcb', 'kmmoder0001', ANAHTAR_DCB, 'KARTAL', modAnahtar);
    a.yer(17, 0); b.yer(20, 0); m.yer(17, 0);
    await bekleMs(60);
    // 1) Dürtme yalnız kendi kanalındakine
    m.mqtt(yayinPaketi('digicbserver/x/kmkulla0002', 'u', 0, false, 0));
    esit((await b.topla(durtme, 250)).length, 0, 'baska kanaldaki dusurulemez');
    b.yer(17, 1); await bekleMs(40);
    m.mqtt(yayinPaketi('digicbserver/x/kmkulla0002', 'u', 0, false, 0));
    esit((await b.topla(durtme, 250)).length, 0, 'ayni kanal baska mod: dusurulemez');
    m.mqtt(yayinPaketi('digicbserver/x/kmkulla0001', 'u', 0, false, 0));
    esit((await a.bekle(durtme, 2000)).yuk, 'u', 'kendi kanalindaki dusurulur');
    m.mqtt(yayinPaketi('digicbserver/x/kmkulla0001', 'k', 0, false, 0));
    await bekleMs(80);
    esit(a.kapandi, false, 'kanal moderatoru baglanti kesemez');
    // 2) Üstüne konuş yalnız kendi kanalında; kayda düşer
    m.yer(17, 0, { ovr: true }); await bekleMs(1700);
    a.ses(20, 0, 'a20'); await bekleMs(40); m.ses(20, 0, 'm20');
    esit(await duyulan(b), 'a20', 'baska kanalda ustune konusamaz');
    await bekleMs(800);
    a.ses(17, 0, 'a17'); await bekleMs(40); m.ses(17, 0, 'm17');
    esit(await duyulan(b), 'a17,m17', 'kendi kanalinda ustune konusur');
    const u = K.araci.web.ustuneTeslim;
    esit(`${u.length},${u[0] && u[0].id},${u[0] && u[0].ch},${u[0] && u[0].md},${u[0] && u[0].mod}`, '1,kmkulla0001,17,0,KARTAL', 'ustune konus kaydi');
    // 3) Engel: 17 FM'de konuşamaz + duymaz, kısıt bandı yalnız ona; 20 FM ve 17 AM serbest
    await bekleMs(1700);
    await a.topla(durtme, 20); await a.topla(sesler, 20); await m.topla(sesler, 20);
    K.araci.esitUygula({ ...temel, chbans: { kmkulla0001: [[17, 0, 2, 0], [1000, 0, 2, 0]] } });
    esit((await a.bekle(liste, 2000)).yuk, '{"l":[[17,0,3]]}', 'kisiye ozel kisit listesi');
    esit((await b.topla(liste, 150)).length, 0, 'digerlerine gitmez');
    a.ses(17, 0, 'yasak'); await bekleMs(30); a.ses(17, 1, 'am'); a.ses(20, 0, 'yirmi');
    esit(await duyulan(b), 'am,yirmi', 'engelli yalniz 17 FM de konusamaz');
    esit((await a.bekle(durtme, 2000)).yuk, 'u', 'engellide mandal duser');
    await bekleMs(700);
    await a.topla(sesler, 20);   // kendi sesinin kopyaları
    b.ses(17, 0, 'b17'); b.ses(20, 0, 'b20');
    esit(await duyulan(a), 'b20', 'engelli 17 FM i duymaz, 20 yi duyar');
    // 4) Yeniden bağlanınca / alan gelmeyince sürer; süresi dolunca kalkar ve bant silinir
    K.araci.esitUygula({ ...temel });
    esit(K.araci.web.kanalEngel.size, 1, 'alan yoksa korunur');
    K.araci.esitUygula({ ...temel, chbans: { kmkulla0001: [[17, 0, 2, Math.floor(Date.now() / 1000) - 5]] } });
    esit((await a.bekle(liste, 2000)).yuk, '{"l":[]}', 'suresi dolunca bant kalkar');
    // 5) Kanal susturması: sessiz, dürtme ve bant yok, duymaya devam eder
    K.araci.esitUygula({ ...temel, chbans: { kmkulla0001: [[17, 0, 1, 0]] } });
    await bekleMs(700);
    await b.topla(sesler, 20);
    a.ses(17, 0, 'sus'); await bekleMs(30); a.ses(20, 0, 'serbest');
    esit(await duyulan(b), 'serbest', 'susturma yalniz o kanalda');
    esit((await a.topla(durtme, 150)).length + (await a.topla(liste, 50)).length, 0, 'susturma bildirilmez');
    await bekleMs(700);
    await a.topla(sesler, 20);
    b.ses(17, 0, 'duyar');
    esit(await duyulan(a), 'duyar', 'susturulan duymaya devam eder');
    // 6) Bozuk yetki alanı = hiçbir kanal; moderatörün kendisi engellenemez
    K.araci.esitUygula({ ...temel, mods: [{ ...temel.mods[0], s: 'bozuk' }], chbans: { kmmoder0001: [[17, 0, 2, 0]] } });
    await bekleMs(100);
    esit(K.araci.kapsamda(K.araci.moderator(Array.from(K.araci.istemciler).find((c) => c.iid === 'kmmoder0001')), 17, 0), false, 'bozuk alan yetki vermez');
    await b.topla(sesler, 700);
    m.ses(17, 0, 'mod');
    esit(await duyulan(b), 'mod', 'moderator engelden muaf');
  });

  await sina('eski surum kapisi calisma dosyasindan: kapaninca eski duser + rc 5, imzali etkilenmez, acilinca yine baglanir', async () => {
    const dosya = path.join(os.tmpdir(), `cb-kapi-${process.pid}.json`);
    fs.writeFileSync(dosya, JSON.stringify({ ownTopics: 'enforce', legacy: true }));
    const T = await sunucuKur({ cb: { legacy: true, runtimeFile: dosya, appKeys: { dcb: ANAHTAR_DCB, dv: ANAHTAR_DV } } }, 'T');
    const ortak = (iid) => ({ kimlik: `chwi-${iid}`, kullanici: 'dvcb', parola: 'dvcb-27MHz' });
    const yaz = (legacy, dk) => {
      fs.writeFileSync(dosya, JSON.stringify({ ownTopics: 'enforce', legacy }));
      fs.utimesSync(dosya, new Date(), new Date(Date.now() + dk * 1000));
      T.araci.calismaDosyasiOku();
    };
    const e = await istemci(T.port); esit(await mqttBaglan(e, ortak('kapieski0001')), 0, 'acikken eski baglanir');
    const d = await istemci(T.port); esit(await mqttBaglan(d, yeniKimlik('dcb', 'kapiyeni0001', ANAHTAR_DCB)), 0, 'imzali');
    yaz(false, 5);
    await new Promise((r) => setTimeout(r, 1500));
    esit(`${e.kapandi},${d.kapandi}`, 'true,false', 'kapaninca yalniz eski duser');
    const e2 = await istemci(T.port); esit(await mqttBaglan(e2, ortak('kapieski0002')), 5, 'kapaliyken rc 5');
    const v = await istemci(T.port); esit(await mqttBaglan(v, yeniKimlik('dv', 'kapiyeni0002', ANAHTAR_DV)), 0, 'Digi Voice imzali baglanir');
    yaz(true, 10);
    const e3 = await istemci(T.port); esit(await mqttBaglan(e3, ortak('kapieski0003')), 0, 'yeniden acilinca baglanir');
    fs.unlinkSync(dosya);
  });

  await sina('rozet listesi: k/2 yukunde r, degisince hemen dagitilir, kisisel engel listesinde de var, eski web de yok', async () => {
    const R = await sunucuKur({ cb: { appKeys: { dcb: ANAHTAR_DCB, dv: ANAHTAR_DV } } }, 'R');
    const c = await istemci(R.port);
    esit(await mqttBaglan(c, yeniKimlik('dv', 'rozetkul0001', ANAHTAR_DV)), 0, 'rc');
    const k2 = (e) => e.t === 'PUBLISH' && e.konu === 'digicbserver/k/2';
    c.mqtt(abonePaketi(5, [['digicbserver/k/2', 0]]));
    esit((await c.bekle(k2, 2000)).yuk, '{"l":[]}', 'rol yokken eski bicim');
    const w = (m, ek) => R.araci.esitUygula({ ok: true, chlocks: [], roles: { a: ['ULAK'], m }, ...ek });
    w({ KARTAL: '' });
    esit((await c.bekle(k2, 2000)).yuk, '{"l":[],"r":{"a":["ULAK"],"m":{"KARTAL":""}}}', 'SupMod');
    w({ KARTAL: '' });
    esit((await c.topla(k2, 200)).length, 0, 'degismediyse gonderilmez');
    w({ KARTAL: '17' });
    esit((await c.bekle(k2, 2000)).yuk, '{"l":[],"r":{"a":["ULAK"],"m":{"KARTAL":"17"}}}', 'kanal moderatoru oldu');
    w({ KARTAL: '17' }, { chbans: { rozetkul0001: [[17, 0, 2, 0]] } });
    esit((await c.bekle(k2, 2000)).yuk, '{"l":[[17,0,3]],"r":{"a":["ULAK"],"m":{"KARTAL":"17"}}}', 'kisisel listede de');
  });

  await sina('denetim botu: muaf ses gitmez, bildirim denetlenir, dusurur ve web kuyruguna yazar, ad korunur, bot konusamaz', async () => {
    const ANAHTAR_BOT = 'bot-test-anahtari-0123456789abcdef0123456789';
    const B = await sunucuKur({ cb: { appKeys: { dcb: ANAHTAR_DCB, dv: ANAHTAR_DV, bot: ANAHTAR_BOT } } }, 'BOT');
    const bagla = async (uyg, id, anahtar, ad) => {
      const c = await istemci(B.port);
      esit(await mqttBaglan(c, yeniKimlik(uyg, id, anahtar)), 0, `${id} rc`);
      if (ad) { c.mqtt(yayinPaketi(`digicbserver/p/${id}`, JSON.stringify({ name: ad, ch: 19, md: 0, tx: false }), 0, true, 0)); }
      return c;
    };
    const pk = (m) => Buffer.concat([Buffer.from([1, 0, 0, 0, 2, 0]), Buffer.from(m)]);
    const bot = await bagla('bot', 'digicbbotfm', ANAHTAR_BOT, 'Digi CB');
    bot.mqtt(abonePaketi(5, [['digicbserver/a/+/+', 0]]));
    await bot.bekle((e) => e.t === 'SUBACK', 2000);
    const kisi = await bagla('dcb', 'botkisi0001', ANAHTAR_DCB, 'KARTAL');
    kisi.mqtt(abonePaketi(6, [['digicbserver/x/botkisi0001', 0], ['digicbserver/a/+/+', 0]]));
    await kisi.bekle((e) => e.t === 'SUBACK', 2000);
    const mod = await bagla('dcb', 'botmod00001', ANAHTAR_DCB, null);
    const modC = Array.from(B.araci.istemciler).find((c) => c.iid === 'botmod00001');
    modC.yoneticiHash = 'h1';
    B.araci.web.modlar.set('h1', { nick: 'MOD', id: 'botmod00001', p: new Set() });
    const ses = (e) => e.t === 'PUBLISH' && e.konu.startsWith('digicbserver/a/');
    mod.mqtt(yayinPaketi('digicbserver/a/20/botmod00001', pk('muaf'), 0, false, 0));
    kisi.mqtt(yayinPaketi('digicbserver/a/19/botkisi0001', pk('kisi'), 0, false, 0));
    const g = (await bot.topla(ses, 300)).map((e) => e.konu).join(',');
    esit(g, 'digicbserver/a/19/botkisi0001', 'bot yalniz muaf olmayani duyar');

    const bildir = (o, kim = bot) => kim.mqtt(yayinPaketi('digicbserver/bot', JSON.stringify(o), 0, false, 0));
    bildir({ id: 'botmod00001', ch: 20, md: 0, t: 'stuck', u: true });           // muaf
    bildir({ id: 'botkisi0001', ch: 21, md: 0, t: 'stuck', u: true });           // o kanalda konuşmadı
    bildir({ id: 'botkisi0001', ch: 19, md: 0, t: 'uydurma', u: true });         // bilinmeyen tür
    bildir({ id: 'botkisi0001', ch: 19, md: 0, t: 'stuck', u: true }, kisi);     // bot değil
    await bekle(80);
    esit(B.araci.web.botOlay.length, 0, 'gecersiz bildirimler atildi');
    bildir({ id: 'botkisi0001', ch: 19, md: 0, t: 'stuck', u: true, w: true });
    const x = await kisi.bekle((e) => e.t === 'PUBLISH' && e.konu === 'digicbserver/x/botkisi0001', 2000);
    esit(x.yuk, 'u', 'durtme');
    esit(B.araci.web.botOlay.map((o) => `${o.id}:${o.t}:${o.u}:${o.w}`).join(','), 'botkisi0001:stuck:1:1', 'web kuyrugu');
    await kisi.topla(ses, 50);   // önceki iki ses kuyruktan alınır
    kisi.mqtt(yayinPaketi('digicbserver/a/19/botkisi0001', pk('kesik'), 0, false, 0));
    bot.mqtt(yayinPaketi('digicbserver/a/19/digicbbotfm', pk('bot'), 0, false, 0));
    esit((await bot.topla(ses, 250)).length + (await kisi.topla(ses, 50)).length, 0, 'dusurulenin ve botun sesi iletilmez');

    esit(await mqttBaglan(await istemci(B.port), yeniKimlik('dcb', 'digicbbotfm', ANAHTAR_DCB)), 2, 'bot kimligi baskasina kapali');
    const taklit = await istemci(B.port);
    esit(await mqttBaglan(taklit, yeniKimlik('dv', 'bottaklit01', ANAHTAR_DV)), 0, 'taklit rc');
    taklit.mqtt(yayinPaketi('digicbserver/p/bottaklit01', JSON.stringify({ name: 'DIGI CB', ch: 9, tx: false }), 0, false, 0));
    await taklit.bekle((e) => e.t === 'CLOSE', 3000);
  });
  await sina('acil anons kimligi: anahtar yoksa rc 4, uygulama anahtari uyarisi anons icin cikmaz', async () => {
    const c = await istemci(D.port);
    esit(await mqttBaglan(c, yeniKimlik('anons', 'afadanahtarsiz', 'yanlis-anahtar-0123456789abcdef0123456789')), 4, 'rc');
    if (D.log.kayit.warn.some((m) => m.includes('uygulama anahtari eksik'))) { throw new Error('gereksiz uyari'); }
  });

  await sina('susturma: ses/SSTV/etkilesim sessizce atilir, TX digerlerine gizlenir, kendisine asli gider, sure biter', async () => {
    const bekleMs = (ms) => new Promise((r) => setTimeout(r, ms));
    const d = await istemci(A.port);
    esit(await mqttBaglan(d, { kimlik: 'kk-sus-d', kullanici: 'u1', parola: 'p1' }), 0, 'rc d');
    d.mqtt(abonePaketi(7, [['chwi/a/41/+', 0], ['chwi/a/24/+', 0], ['chwi/p/+', 0], ['chwi/e/dinleyici01/+', 0]]));
    await d.bekle((e) => e.t === 'SUBACK', 2000);
    const s1 = await istemci(A.port);
    esit(await mqttBaglan(s1, { kimlik: 'chwi-susturx001', kullanici: 'u1', parola: 'p1' }), 0, 'rc s1');
    s1.mqtt(abonePaketi(8, [['chwi/p/+', 0]]));
    await s1.bekle((e) => e.t === 'SUBACK', 2000);
    const s2 = await istemci(A.port);
    esit(await mqttBaglan(s2, { kimlik: 'chwi-susturx002', kullanici: 'u1', parola: 'p1' }), 0, 'rc s2');
    const pr = (e) => e.t === 'PUBLISH' && e.konu === 'chwi/p/susturx001';
    const ses = (e) => e.t === 'PUBLISH' && e.konu.startsWith('chwi/a/');
    const tx = (e) => JSON.parse(e.yuk).tx;

    s1.mqtt(yayinPaketi('chwi/p/susturx001', JSON.stringify({ name: 'SUS', ch: 41, tx: true }), 0, true, 0));
    esit(tx(await d.bekle(pr, 2000)), true, 'susturmadan once tx gorunur');
    // Susturuldu: yayındaki presence diğerlerine TX'siz yeniden gider
    A.araci.esitUygula({ ok: true, mutes: { susturx001: 0 } });
    esit(tx(await d.bekle(pr, 2000)), false, 'susturulunca tx gizlendi');
    // Ses, SSTV, etkileşim atılır; kanal kilidini almaz (s2 hemen konuşur)
    s1.mqtt(yayinPaketi('chwi/a/41/susturx001', 'sus-ses', 0, false, 0));
    s1.mqtt(yayinPaketi('chwi/p/susturx001', JSON.stringify({ name: 'SUS', ch: 24, tx: true, sst: true }), 0, true, 0));
    s1.mqtt(yayinPaketi('chwi/a/24/susturx001', 'sus-sstv', 0, false, 0));
    s1.mqtt(yayinPaketi('chwi/e/dinleyici01/susturx001', '{"t":"selam"}', 0, false, 0));
    s2.mqtt(yayinPaketi('chwi/a/41/susturx002', 's2-ses', 0, false, 0));
    const olaylar = await d.topla((e) => e.t === 'PUBLISH', 400);
    esit(olaylar.filter(ses).map((e) => e.yuk).join(','), 's2-ses', 'yalniz s2 duyulur');
    esit(olaylar.some((e) => e.konu.startsWith('chwi/e/')), false, 'etkilesim atildi');
    const p2 = olaylar.filter(pr).map((e) => JSON.parse(e.yuk));
    esit(p2.length > 0 && p2.every((j) => j.tx === false && j.sst === false), true, 'tx/sst gizli');
    // Kendisine aslı gider (hiçbir şey fark etmez)
    const kendi = (await s1.topla(pr, 300)).map((e) => JSON.parse(e.yuk));
    esit(kendi.some((j) => j.tx === true), true, 'kendisi asli gorur');
    // Kaldırıldı: TX geri gelir, ses geçer
    A.araci.esitUygula({ ok: true, mutes: {} });
    esit(tx(await d.bekle(pr, 2000)), true, 'kaldirilinca tx gorunur');
    await bekleMs(700);
    s1.mqtt(yayinPaketi('chwi/a/41/susturx001', 'serbest', 0, false, 0));
    esit((await d.topla(ses, 300)).map((e) => e.yuk).join(','), 'serbest', 'kaldirilinca ses gecer');
    // Süresi dolmuş susturma etkisiz
    A.araci.esitUygula({ ok: true, mutes: { susturx001: Math.floor(Date.now() / 1000) - 5 } });
    s1.mqtt(yayinPaketi('chwi/a/41/susturx001', 'sure-bitti', 0, false, 0));
    esit((await d.topla(ses, 300)).map((e) => e.yuk).join(','), 'sure-bitti', 'suresi dolan susturma etkisiz');
    // Eski web (mutes alanı yok) önceki listeyi bozmaz
    A.araci.esitUygula({ ok: true, mutes: { susturx001: 0 } });
    A.araci.esitUygula({ ok: true });
    esit(A.araci.susturuldu(Array.from(A.araci.istemciler).find((c) => c.iid === 'susturx001')), true, 'alan yoksa liste korunur');
    A.araci.esitUygula({ ok: true, mutes: {} });
  });

  await sina('yonetici kesti: Digi CB disi istemci 10 dk yeniden baglanamaz, sure bitince baglanir', async () => {
    const k1 = await istemci(A.port);
    esit(await mqttBaglan(k1, { kimlik: 'chwi-kesik00001', kullanici: 'u1', parola: 'p1' }), 0, 'ilk baglanti');
    const ic = Array.from(A.araci.istemciler).find((c) => c.iid === 'kesik00001');
    A.araci.kesDurt(ic, 'yonetici-kesti');
    await k1.bekle((e) => e.t === 'CLOSE', 2000);
    const k2 = await istemci(A.port);
    esit(await mqttBaglan(k2, { kimlik: 'chwi-kesik00001', kullanici: 'u1', parola: 'p1' }), 5, 'kesilen yeniden baglanamaz');
    A.araci.web.kesilen.set('kesik00001', Date.now() - 1);
    const k3 = await istemci(A.port);
    esit(await mqttBaglan(k3, { kimlik: 'chwi-kesik00001', kullanici: 'u1', parola: 'p1' }), 0, 'sure bitince baglanir');
    esit(A.araci.web.kesilen.has('kesik00001'), false, 'kayit silindi');
  });

  /* ── Eski sürüm (ortak parola) kimlik koruması ─────────────────────────── */
  const ESKI = (iid, surev) => ({ kimlik: `chwi-${iid}`, kullanici: 'dvcb', parola: 'dvcb-27MHz', surev });
  const sunucudaki = (S, iid) => Array.from(S.araci.istemciler).find((c) => c.baglandi && !c.kapali && c.iid === iid);

  await sina('varsayilan ayar: eski ortak parola kabul edilmez (rc 5), imzali baglanir', async () => {
    const V = await sunucuKur({ cb: { appKeys: { dcb: ANAHTAR_DCB, dv: ANAHTAR_DV } } }, 'V');
    const e = await istemci(V.port);
    esit(await mqttBaglan(e, ESKI('varsayilan01')), 5, 'eski rc');
    const y = await istemci(V.port);
    esit(await mqttBaglan(y, yeniKimlik('dcb', 'varsayilan02', ANAHTAR_DCB)), 0, 'imzali rc');
    y.kapat();
  });

  await sina('eski surum bagli imzali kurulumu devralamaz (rc 2), imzali bagli kalir', async () => {
    const y = await istemci(D.port);
    esit(await mqttBaglan(y, yeniKimlik('dcb', 'korumali001', ANAHTAR_DCB)), 0, 'imzali rc');
    const e = await istemci(D.port);
    esit(await mqttBaglan(e, ESKI('korumali001')), 2, 'eski rc');
    if (!sunucudaki(D, 'korumali001')) { throw new Error('imzali baglanti dusuruldu'); }
    y.kapat();
    await bekle(150);
    const e2 = await istemci(D.port);
    esit(await mqttBaglan(e2, ESKI('korumali001')), 2, 'imzali ayrildiktan sonra eski rc');
  });

  await sina('eski surum: baska adreste etkin kimlik devralinamaz (rc 3); ayni adres ve sessiz baglanti devralinir', async () => {
    const a = await istemci(D.port);
    esit(await mqttBaglan(a, ESKI('devralma001', 30)), 0, 'ilk rc');
    const sa = sunucudaki(D, 'devralma001');
    sa.ip = '203.0.113.7';
    const b = await istemci(D.port);
    esit(await mqttBaglan(b, ESKI('devralma001', 30)), 3, 'baska adres rc');
    if (sunucudaki(D, 'devralma001') !== sa) { throw new Error('etkin baglanti dusuruldu'); }
    sa.gorulen = Date.now() - 31000;
    const c = await istemci(D.port);
    esit(await mqttBaglan(c, ESKI('devralma001', 30)), 0, 'sessiz baglanti devralma rc');
    await a.bekle((e) => e.t === 'CLOSE', 2000);
    const d = await istemci(D.port);
    esit(await mqttBaglan(d, ESKI('devralma001', 30)), 0, 'ayni adres devralma rc');
    d.kapat();
  });

  await sina('imzali uygulama kendi kimligini baska adresten devralir', async () => {
    const a = await istemci(D.port);
    esit(await mqttBaglan(a, yeniKimlik('dcb', 'imzalidev01', ANAHTAR_DCB)), 0, 'ilk rc');
    sunucudaki(D, 'imzalidev01').ip = '203.0.113.8';
    const b = await istemci(D.port);
    esit(await mqttBaglan(b, yeniKimlik('dcb', 'imzalidev01', ANAHTAR_DCB)), 0, 'devralma rc');
    await a.bekle((e) => e.t === 'CLOSE', 2000);
    b.kapat();
  });

  await sina('eski surum gecisi suresiz aciksa baslangicta uyarilir', async () => {
    if (!D.log.kayit.warn.some((m) => m.includes('suresiz acik'))) { throw new Error('uyari yok'); }
  });

  /* ── Abone dizini, kişiye özel konular, sınırlar ───────────────────────── */

  await sina('abone dizini: aday filtreler tek tek eslestirmeyle ayni sonucu verir', async () => {
    const sev = ['digicbserver', 'a', 'p', '19', 'x1', '+', '#'];
    let rnd = 12345;
    const r = (n) => { rnd = (rnd * 1103515245 + 12345) & 0x7fffffff; return rnd % n; };
    for (let i = 0; i < 20000; i += 1) {
      const konu = Array.from({ length: 1 + r(5) }, () => sev[r(5)]).join('/');
      const fp = Array.from({ length: 1 + r(5) }, () => sev[r(6)]);
      if (r(3) === 0) { fp.push('#'); }
      const f = fp.join('/');
      const beklenen = _sinama.eslesir(f, konu);
      const gelen = _sinama.konuAdaylari(konu).includes(f);
      if (beklenen !== gelen) { throw new Error(`filtre ${f} konu ${konu}: eslesir ${beklenen}, dizin ${gelen}`); }
    }
    if (_sinama.konuAdaylari('a/b/c/d/e/f/g') !== null) { throw new Error('derin konu yavas yola dusmedi'); }
  });

  await sina('vasiyet yonetim / baskasinin konusuna birakilamaz: hedef kesilmez, sahte presence yayilmaz', async () => {
    const kurban = await istemci(D.port);
    esit(await mqttBaglan(kurban, yeniKimlik('dcb', 'vaskurban01', ANAHTAR_DCB)), 0, 'kurban rc');
    kurban.mqtt(abonePaketi(1, [['digicbserver/x/vaskurban01', 0], ['digicbserver/p/+', 1]]));
    await kurban.bekle((e) => e.t === 'SUBACK', 2000);
    for (const [iid, konu] of [['vassaldir01', 'digicbserver/x/vaskurban01'], ['vassaldir02', 'digicbserver/p/vaskurban01'],
      ['vassaldir03', 'digicbserver/e/vaskurban01/vassaldir03']]) {
      const s = await istemci(D.port);
      esit(await mqttBaglan(s, { ...yeniKimlik('dcb', iid, ANAHTAR_DCB),
        vasiyet: { konu, yuk: Buffer.from('k'), qos: 0, tut: true } }), 0, `saldirgan rc (${konu})`);
      s.soket.destroy();
    }
    await bekle(400);
    const gelen = kurban.kuyruk.filter((e) => e.t === 'PUBLISH' && /vaskurban01/.test(e.konu));
    if (gelen.length) { throw new Error(`kurbana vasiyet ulasti: ${gelen.map((e) => e.konu).join(',')}`); }
    if (!sunucudaki(D, 'vaskurban01')) { throw new Error('kurban dusuruldu'); }
    // Kendi presence konusuna vasiyet çalışmaya devam eder
    const d = await istemci(D.port);
    esit(await mqttBaglan(d, { ...yeniKimlik('dcb', 'vasduzgun01', ANAHTAR_DCB),
      vasiyet: { konu: 'digicbserver/p/vasduzgun01', yuk: Buffer.alloc(0), qos: 1, tut: true } }), 0, 'duzgun rc');
    d.soket.destroy();
    await kurban.bekle((e) => e.t === 'PUBLISH' && e.konu === 'digicbserver/p/vasduzgun01', 2000);
    kurban.kapat();
  });

  await sina('etkilesim yalniz hedefe gider; joker abone baskasinin etkilesimini goremez', async () => {
    const hedef = await istemci(D.port);
    esit(await mqttBaglan(hedef, yeniKimlik('dcb', 'etkhedef001', ANAHTAR_DCB)), 0, 'hedef rc');
    hedef.mqtt(abonePaketi(1, [['digicbserver/e/etkhedef001/+', 0]]));
    await hedef.bekle((e) => e.t === 'SUBACK', 2000);
    const meraklı = await istemci(D.port);
    esit(await mqttBaglan(meraklı, yeniKimlik('dcb', 'etkmerakli1', ANAHTAR_DCB)), 0, 'merakli rc');
    meraklı.mqtt(abonePaketi(1, [['#', 0], ['digicbserver/e/+/+', 0], ['digicbserver/e/etkhedef001/+', 0]]));
    await meraklı.bekle((e) => e.t === 'SUBACK', 2000);
    const g = await istemci(D.port);
    esit(await mqttBaglan(g, yeniKimlik('dcb', 'etkgonderen', ANAHTAR_DCB)), 0, 'gonderen rc');
    g.mqtt(yayinPaketi('digicbserver/e/etkhedef001/etkgonderen', '{"t":"s"}', 0, false));
    await hedef.bekle((e) => e.t === 'PUBLISH' && e.konu === 'digicbserver/e/etkhedef001/etkgonderen', 2000);
    await bekle(200);
    if (meraklı.kuyruk.some((e) => e.t === 'PUBLISH' && e.konu.startsWith('digicbserver/e/'))) { throw new Error('joker abone etkilesimi gordu'); }
    hedef.kapat(); meraklı.kapat(); g.kapat();
  });

  await sina('tutma: yalniz presence / yol durumu ve kucuk yuk tutulur, digerleri tutulmadan dagitilir', async () => {
    const y = await istemci(D.port);
    esit(await mqttBaglan(y, yeniKimlik('dcb', 'tutyayinci1', ANAHTAR_DCB)), 0, 'rc');
    y.mqtt(yayinPaketi('digicbserver/zz/tutyayinci1', 'X', 1, true, 2));
    y.mqtt(yayinPaketi('digicbserver/p/tutyayinci1', JSON.stringify({ ch: 3, name: 'BUYUK', dolgu: 'x'.repeat(9000) }), 1, true, 3));
    y.mqtt(yayinPaketi('digicbserver/y/tutdeneme1', '{"d":1}', 1, true, 4));
    await y.bekle((e) => e.t === 'PUBACK' && e.pid === 4, 2000);
    const t = D.araci.tutulan;
    if (t.has('digicbserver/zz/tutyayinci1')) { throw new Error('kapsam disi konu tutuldu'); }
    if (t.has('digicbserver/p/tutyayinci1')) { throw new Error('buyuk yuk tutuldu'); }
    if (!t.has('digicbserver/y/tutdeneme1')) { throw new Error('yol durumu tutulmadi'); }
    y.mqtt(yayinPaketi('digicbserver/y/tutdeneme1', '', 1, true, 5));
    await y.bekle((e) => e.t === 'PUBACK' && e.pid === 5, 2000);
    y.kapat();
  });

  await sina('adres siniri: bir adresten cb.maxPerIp fazlasi reddedilir, ayrilinca yer acilir; okumayan istemci dusurulur', async () => {
    const S = await sunucuKur({ cb: { appKeys: { dcb: ANAHTAR_DCB }, maxPerIp: 3 } }, 'S');
    const sahte = (ip) => {
      const o = { remoteAddress: ip, yazilan: [], bitti: null, writableLength: 0, readableFlowing: true,
        on() {}, once() {}, setNoDelay() {}, resume() {}, destroy() {},
        write(d) { o.yazilan.push(d); return true; }, end(d) { o.bitti = d ? String(d) : ''; } };
      return o;
    };
    const kabul = [];
    for (let i = 0; i < 3; i += 1) { const s = sahte('203.0.113.50'); S.araci.kabulEt(s, Buffer.alloc(0)); kabul.push(s); }
    if (kabul.some((s) => s.bitti !== null)) { throw new Error('sinir altinda reddedildi'); }
    const fazla = sahte('203.0.113.50');
    S.araci.kabulEt(fazla, Buffer.alloc(0));
    if (!/^HTTP\/1\.1 503/.test(fazla.bitti || '')) { throw new Error('sinir ustu kabul edildi'); }
    const baska = sahte('203.0.113.51');
    S.araci.kabulEt(baska, Buffer.alloc(0));
    if (baska.bitti !== null) { throw new Error('baska adres reddedildi'); }
    const ilk = Array.from(S.araci.istemciler).find((c) => c.soket === kabul[0]);
    S.araci.kapat(ilk, 'sinama', false);
    const yeni = sahte('203.0.113.50');
    S.araci.kabulEt(yeni, Buffer.alloc(0));
    if (yeni.bitti !== null) { throw new Error('yer acildiktan sonra reddedildi'); }
    // Yerel adres (anons, sınamalar) sınıra takılmaz
    for (let i = 0; i < 6; i += 1) { const s = sahte('127.0.0.1'); S.araci.kabulEt(s, Buffer.alloc(0)); if (s.bitti !== null) { throw new Error('yerel adres reddedildi'); } }
    // Okumayan istemci
    const tikali = Array.from(S.araci.istemciler).find((c) => c.soket === baska);
    baska.writableLength = 5 * 1024 * 1024;
    S.araci.gonderSoket(tikali, Buffer.from('x'));
    if (!tikali.kapali) { throw new Error('okumayan istemci dusurulmedi'); }
    for (const c of Array.from(S.araci.istemciler)) { S.araci.kapat(c, 'sinama', false); }
    if (S.araci.ipSayac.size !== 0) { throw new Error(`adres sayaci sizdi: ${S.araci.ipSayac.size}`); }
    if (S.araci.aboneDizin.size !== 0) { throw new Error('abone dizini sizdi'); }
  });

  await sina('seyrek presence: yetenekli istemci degismeyen tazelemeyi almaz, eski istemci alir; degisiklik, sure ve ayrilis ikisine de gider', async () => {
    const yeniA = await istemci(D.port);
    esit(await mqttBaglan(yeniA, yeniKimlik('dcb', 'seyrekyeni1', ANAHTAR_DCB)), 0, 'yetenekli rc');
    yeniA.mqtt(abonePaketi(1, [['digicbserver/p/+', 1], ['digicbserver/k/1', 0]]));
    const onay = await yeniA.bekle((e) => e.t === 'PUBLISH' && e.konu === 'digicbserver/k/1', 2000);
    esit(JSON.parse(onay.yuk.toString()).ttl, 900, 'yetenek onayi ttl');
    const eskiA = await istemci(D.port);
    esit(await mqttBaglan(eskiA, yeniKimlik('dcb', 'seyrekeski1', ANAHTAR_DCB)), 0, 'eski rc');
    eskiA.mqtt(abonePaketi(1, [['digicbserver/p/+', 1]]));
    await eskiA.bekle((e) => e.t === 'SUBACK', 2000);
    const y = await istemci(D.port);
    esit(await mqttBaglan(y, yeniKimlik('dcb', 'seyrekyayin', ANAHTAR_DCB)), 0, 'yayinci rc');
    const konu = 'digicbserver/p/seyrekyayin';
    let pid = 10;
    const yayinla = async (o) => {
      pid += 1;
      y.mqtt(yayinPaketi(konu, JSON.stringify(o), 1, true, pid));
      await y.bekle((e) => e.t === 'PUBACK' && e.pid === pid, 2000);
      await bekle(120);
    };
    const al = (c) => { const n = c.kuyruk.filter((e) => e.t === 'PUBLISH' && e.konu === konu); c.kuyruk = c.kuyruk.filter((e) => !(e.t === 'PUBLISH' && e.konu === konu)); return n; };
    const p0 = { ch: 12, name: 'SEYREK', tx: false, lat: 41.0, lon: 29.0, app: 'dcb' };
    await yayinla(p0);
    esit(`${al(yeniA).length},${al(eskiA).length}`, '1,1', 'ilk presence');
    await yayinla(p0);
    await yayinla({ ...p0, lat: 41.001, lon: 29.001 });
    esit(`${al(yeniA).length},${al(eskiA).length}`, '0,2', 'degismeyen tazeleme (kucuk konum oynamasi dahil)');
    await yayinla({ ...p0, ch: 13 });
    esit(`${al(yeniA).length},${al(eskiA).length}`, '1,1', 'kanal degisti');
    await yayinla({ ...p0, ch: 13, tx: true, txs: 123 });
    await yayinla({ ...p0, ch: 13 });
    esit(`${al(yeniA).length},${al(eskiA).length}`, '2,2', 'tx acildi / kapandi');
    await yayinla({ ...p0, ch: 13, lat: 41.2 });
    esit(`${al(yeniA).length},${al(eskiA).length}`, '1,1', 'konum belirgin degisti');
    await yayinla({ ...p0, ch: 13, lat: 41.2 });
    esit(`${al(yeniA).length},${al(eskiA).length}`, '0,1', 'yine tazeleme');
    sunucudaki(D, 'seyrekyayin').sonSeyrek.zaman -= 11 * 60 * 1000;
    await yayinla({ ...p0, ch: 13, lat: 41.2 });
    esit(`${al(yeniA).length},${al(eskiA).length}`, '1,1', '10 dk doldu: tam kopya');
    // Yetenek konusuna istemci yayınlayamaz
    y.mqtt(yayinPaketi('digicbserver/k/1', '{"ttl":1}', 0, false));
    await bekle(150);
    if (yeniA.kuyruk.some((e) => e.t === 'PUBLISH' && e.konu === 'digicbserver/k/1')) { throw new Error('yetenek konusuna yayin iletildi'); }
    // Geç bağlanan yetenekli istemci tutulan tam kopyayı alır
    const gec = await istemci(D.port);
    esit(await mqttBaglan(gec, yeniKimlik('dcb', 'seyrekgec01', ANAHTAR_DCB)), 0, 'gec rc');
    gec.mqtt(abonePaketi(1, [['digicbserver/k/1', 0], ['digicbserver/p/+', 1]]));
    await gec.bekle((e) => e.t === 'PUBLISH' && e.konu === konu && e.yuk.length > 0, 2000);
    // Vasiyetsiz kopma: broker presence'ı siler, herkese boş kayıt gider
    y.soket.destroy();
    for (const c of [yeniA, eskiA, gec]) { await c.bekle((e) => e.t === 'PUBLISH' && e.konu === konu && e.yuk.length === 0, 2000); }
    if (D.araci.tutulan.has(konu)) { throw new Error('ayrilan istemcinin presence kaydi kaldi'); }
    yeniA.kapat(); eskiA.kapat(); gec.kapat();
  });

  /* ── 2026-12-25 sunucu incelemesi düzeltmeleri ── */

  const sahteSoket = (ip) => {
    const o = { remoteAddress: ip, yazilan: [], bitti: null, writableLength: 0, readableFlowing: true,
      on() {}, once() {}, setNoDelay() {}, resume() {}, destroy() {},
      write(d) { o.yazilan.push(d); return true; }, end(d) { o.bitti = d ? String(d) : ''; } };
    return o;
  };

  await sina('adres sayaci: WebSocket olmayan HTTP istekleri sayaci kalici artirmaz', async () => {
    const S = await sunucuKur({ cb: { appKeys: { dcb: ANAHTAR_DCB }, maxPerIp: 5 } }, 'S2');
    for (let i = 0; i < 40; i += 1) {
      const s = sahteSoket('203.0.113.77');
      S.araci.kabulEt(s, Buffer.from('GET / HTTP/1.1\r\nHost: x\r\n\r\n'));
      if (!/^HTTP\/1\.1 4(26|00)/.test(s.bitti || '')) { throw new Error(`istek ${i}: 4xx bekleniyordu, gelen ${String(s.bitti).split('\r\n')[0]}`); }
    }
    if (S.araci.ipSayac.has('203.0.113.77')) { throw new Error(`adres sayaci sizdi: ${JSON.stringify(S.araci.ipSayac.get('203.0.113.77'))}`); }
    const s = sahteSoket('203.0.113.77');
    S.araci.kabulEt(s, Buffer.alloc(0));
    if (s.bitti !== null) { throw new Error('40 duz istekten sonra adres reddedildi'); }
    for (const c of Array.from(S.araci.istemciler)) { S.araci.kapat(c, 'sinama', false); }
    esit(S.araci.ipSayac.size, 0, 'adres sayaci bosalmali');
  });

  await sina('vasiyet: yetenek (k/), kanal uyarisi (n/) ve cok derin konuya birakilamaz; kendi presence konusuna birakilir', async () => {
    const dinleyen = await istemci(D.port);
    esit(await mqttBaglan(dinleyen, yeniKimlik('dcb', 'vasdinle001', ANAHTAR_DCB)), 0, 'dinleyen rc');
    dinleyen.mqtt(abonePaketi(1, [['digicbserver/#', 0]]));
    await dinleyen.bekle((e) => e.t === 'SUBACK', 2000);
    const dene = async (iid, konu) => {
      const k = await istemci(D.port);
      esit(await mqttBaglan(k, { ...yeniKimlik('dcb', iid, ANAHTAR_DCB), vasiyet: { konu, yuk: Buffer.from('{"l":[[19,0,3]]}'), qos: 0, tut: false } }), 0, `${iid} rc`);
      const ic = Array.from(D.araci.istemciler).find((c) => c.iid === iid);
      const var_ = ic.vasiyet !== null;
      k.soket.destroy();
      await bekle(200);
      return var_;
    };
    if (await dene('vaskisit001', 'digicbserver/k/2')) { throw new Error('k/ vasiyeti kabul edildi'); }
    if (await dene('vasuyari001', 'digicbserver/n/vasdinle001')) { throw new Error('n/ vasiyeti kabul edildi'); }
    if (await dene('vasderin001', 'digicbserver/a/1/b/c/d/e/f')) { throw new Error('derin vasiyet kabul edildi'); }
    if (dinleyen.kuyruk.some((e) => e.t === 'PUBLISH' && /^digicbserver\/(k\/2|n\/|a\/1\/b)/.test(e.konu))) { throw new Error('yasak vasiyet dagitildi'); }
    if (!(await dene('vaskendi001', 'digicbserver/p/vaskendi001'))) { throw new Error('kendi presence vasiyeti reddedildi'); }
    dinleyen.kapat();
  });

  await sina('yayin: cok derin konu ve asiri buyuk ses paketi iletilmez; normal ses iletilir', async () => {
    const al = await istemci(D.port);
    esit(await mqttBaglan(al, yeniKimlik('dcb', 'derinalici1', ANAHTAR_DCB)), 0, 'alici rc');
    al.mqtt(abonePaketi(1, [['digicbserver/#', 0]]));
    await al.bekle((e) => e.t === 'SUBACK', 2000);
    const gon = await istemci(D.port);
    esit(await mqttBaglan(gon, yeniKimlik('dcb', 'deringonder', ANAHTAR_DCB)), 0, 'gonderen rc');
    const ic = Array.from(D.araci.istemciler).find((c) => c.iid === 'deringonder');
    const once = ic.dusen;
    gon.mqtt(yayinPaketi('digicbserver/a/33/x/y/z/w/v', 'DERIN', 0, false));
    gon.mqtt(yayinPaketi('digicbserver/a/33/deringonder', Buffer.alloc(4097, 1), 0, false));
    gon.mqtt(yayinPaketi('digicbserver/a/33/deringonder', Buffer.alloc(4096, 2), 0, false));
    const gelen = await al.bekle((e) => e.t === 'PUBLISH' && e.konu === 'digicbserver/a/33/deringonder', 2000);
    esit(gelen.yuk.length, 4096, 'sinirdaki ses paketi iletilmeli');
    await bekle(150);
    if (al.kuyruk.some((e) => e.t === 'PUBLISH' && e.konu.startsWith('digicbserver/a/33/x'))) { throw new Error('derin konu iletildi'); }
    if (al.kuyruk.some((e) => e.t === 'PUBLISH' && e.yuk.length === 4097)) { throw new Error('asiri buyuk ses iletildi'); }
    esit(ic.dusen - once, 2, 'iki yayin dusurulmeli');
    // presence (ses degil) 4 KB ustu olabilir
    gon.mqtt(yayinPaketi('digicbserver/p/deringonder', Buffer.from(JSON.stringify({ name: 'DERIN', ch: 33, x: 'a'.repeat(5000) })), 1, true, 7));
    const p = await al.bekle((e) => e.t === 'PUBLISH' && e.konu === 'digicbserver/p/deringonder' && e.yuk.length > 0, 2000);
    if (p.yuk.length < 5000) { throw new Error('buyuk presence kirpildi'); }
    al.kapat(); gon.kapat();
  });

  await sina('tutulan mesaj gonderimi: jokerli abonelikte istemci basina butce, pencere dolunca yenilenir', async () => {
    const S = await sunucuKur({ cb: { appKeys: { dcb: ANAHTAR_DCB } } }, 'S3');
    const yuk = Buffer.alloc(8000, 65);
    for (let i = 0; i < 3000; i += 1) { S.araci.tutulan.set(`digicbserver/p/tut${String(i).padStart(8, '0')}`, { yuk, qos: 1, ts: Date.now() }); }
    const s = sahteSoket('203.0.113.90');
    S.araci.kabulEt(s, Buffer.alloc(0));
    const c = Array.from(S.araci.istemciler).find((x) => x.soket === s);
    c.baglandi = true; c.ws = true; c.kimlik = 'digicbserver-tutsinama1'; c.iid = 'tutsinama1';
    const say = () => s.yazilan.reduce((n, d) => n + d.length, 0);
    S.araci.tutulanlariGonder(c, 'digicbserver/p/+');
    const ilk = say();
    if (ilk > 17 * 1024 * 1024 || ilk < 15 * 1024 * 1024) { throw new Error(`butce uygulanmadi: ${ilk} bayt`); }
    S.araci.tutulanlariGonder(c, 'digicbserver/#');
    esit(say(), ilk, 'butce dolunca ayni pencerede yeniden gonderilmemeli');
    // jokersiz (tek konu) abonelik butceden etkilenmez
    S.araci.tutulanlariGonder(c, 'digicbserver/p/tut00000001');
    if (say() <= ilk) { throw new Error('jokersiz abonelik engellendi'); }
    c.tutPencere = Date.now() - 11000;
    const once = say();
    S.araci.tutulanlariGonder(c, 'digicbserver/p/+');
    if (say() <= once) { throw new Error('pencere dolunca butce yenilenmedi'); }
    if (!S.log.kayit.warn.some((m) => /tutulan mesaj gonderim siniri/.test(m))) { throw new Error('sinir uyarisi yazilmadi'); }
    S.araci.tutulan.clear();
    S.araci.kapat(c, 'sinama', false);
  });

  await sina('web esitlemesi: basarisiz istekte teslim onaylari korunur, toplam sure siniri takili istegi bitirir, onbellek yazilir ve yuklenir', async () => {
    const https = require('https');
    const { EventEmitter } = require('events');
    const asil = https.request;
    const onbellek = path.join(os.tmpdir(), `cb-web-onbellek-${process.pid}.json`);
    try { fs.unlinkSync(onbellek); } catch (e) { /* yok */ }
    const cfg = { cb: { appKeys: { dcb: ANAHTAR_DCB },
      webSync: { url: 'https://ornek.invalid/api/broker-sync.php', token: 'x'.repeat(40), intervalMs: 3600000, cacheFile: onbellek } } };
    const S = await sunucuKur(cfg, 'S4');
    const gonderilenler = [];
    let kip = 'hata';
    https.request = (secenek, geri) => {
      const istek = new EventEmitter();
      istek.destroy = (err) => { istek.yokEdildi = true; setImmediate(() => istek.emit('error', err || new Error('yok edildi'))); };
      istek.end = (govde) => {
        gonderilenler.push(JSON.parse(String(govde)));
        if (kip === 'takili') { return; }   // hiç yanıt gelmez, soket zaman aşımı da tetiklenmez
        const yanit = new EventEmitter();
        yanit.statusCode = kip === 'hata' ? 401 : 200;
        setImmediate(() => {
          geri(yanit);
          yanit.emit('data', Buffer.from(kip === 'hata' ? '{"ok":false,"error":"unauthorized"}'
            : JSON.stringify({ ok: true, blocks: { install: ['engelli00001'], nick: ['KOTU'], ip: [] }, protected: ['ULAK'],
              admins: [{ h: 'a'.repeat(64), nick: 'ULAK', id: 'yonetici0001' }], mod_protected: [], mods: [], mutes: { sustur000001: 0 },
              chlocks: [[19, 0, 1]], kick: ['atilacak0001'], rename: [], msg: [], unlatch: [] })));
          yanit.emit('end');
        });
      };
      return istek;
    };
    try {
      S.araci.web.adTeslim.push({ id: 'adteslim0001', nick: 'YENI' });
      S.araci.web.uyariTeslim.push({ ch: 9, md: 0, t: 1, n: 1 });
      S.araci.esitle();
      await bekle(60);
      esit(gonderilenler[0].rename_done.length, 1, 'ilk istekte ad onayi gitmeli');
      esit(S.araci.web.adTeslim.length, 1, 'basarisiz istekten sonra ad onayi geri konmali');
      esit(S.araci.web.uyariTeslim.length, 1, 'basarisiz istekten sonra uyari onayi geri konmali');
      esit(S.araci.web.suruyor, false, 'esitleme bitmis olmali');
      esit(S.araci.web.engel.install.size, 0, 'basarisiz yanit listeleri degistirmemeli');
      kip = 'tamam';
      S.araci.esitle();
      await bekle(120);
      esit(gonderilenler[1].rename_done.length, 1, 'ikinci istekte ad onayi yeniden gitmeli');
      esit(gonderilenler[1].chnotice_done.length, 1, 'ikinci istekte uyari onayi yeniden gitmeli');
      esit(S.araci.web.adTeslim.length + S.araci.web.uyariTeslim.length, 0, 'basarili istekten sonra onaylar bosalmali');
      esit(S.araci.web.engel.install.has('engelli00001'), true, 'engel listesi uygulanmali');
      esit(S.araci.web.tamam, true, 'tamam isareti');
      const disk = JSON.parse(fs.readFileSync(onbellek, 'utf8'));
      esit(disk.blocks.install[0], 'engelli00001', 'onbellekte engel');
      if ('kick' in disk || 'rename' in disk || 'msg' in disk) { throw new Error('tek seferlik komutlar onbellege yazildi'); }
      // Yeniden başlatma, web yok: önbellekten yüklenir
      kip = 'hata';
      const T = await sunucuKur(cfg, 'S5');
      esit(T.araci.web.engel.install.has('engelli00001'), true, 'yeniden baslatmada engel onbellekten gelmeli');
      esit(T.araci.web.engel.nick.has('KOTU'), true, 'ad engeli onbellekten gelmeli');
      esit(T.araci.web.korunan.has('ULAK'), true, 'korumali ad onbellekten gelmeli');
      esit(T.araci.web.yoneticiler.size, 1, 'yonetici onbellekten gelmeli');
      esit(T.araci.web.kisit.size, 1, 'kanal kisitlamasi onbellekten gelmeli');
      esit(T.araci.web.tamam, false, 'onbellek gercek esitleme sayilmamali');
      // Takılı istek: toplam süre sınırı bitirir (sınama için kısaltılmış zamanlayıcı)
      kip = 'takili';
      const asilZaman = global.setTimeout;
      global.setTimeout = (fn, ms, ...a) => asilZaman(fn, ms >= 12000 ? 80 : ms, ...a);
      try { T.araci.esitle(); } finally { global.setTimeout = asilZaman; }
      esit(T.araci.web.suruyor, true, 'istek suruyor olmali');
      await bekle(250);
      esit(T.araci.web.suruyor, false, 'toplam sure siniri takili istegi bitirmeli');
      kip = 'tamam';
      T.araci.esitle();
      await bekle(120);
      esit(T.araci.web.tamam, true, 'takilmadan sonra esitleme surmeli');
    } finally {
      https.request = asil;
      try { fs.unlinkSync(onbellek); } catch (e) { /* yok */ }
    }
  });

  await sina('ozel oda: yonetici ayni kimlikle yeniden baglaninca kapanis zamanlayicisi odayi kapatmaz', async () => {
    const S = await sunucuKur({ cb: { appKeys: { dcb: ANAHTAR_DCB } } }, 'S6');
    const s1 = sahteSoket('203.0.113.91');
    S.araci.kabulEt(s1, Buffer.alloc(0));
    const eski = Array.from(S.araci.istemciler).find((x) => x.soket === s1);
    eski.baglandi = true; eski.ws = true; eski.kimlik = 'digicbserver-odasahibi01'; eski.iid = 'odasahibi01';
    S.araci.kimlikler.set(eski.kimlik, eski);
    S.araci.odalar.set('odasahibi01', { kanal: 5, ad: 'ODA', davetli: new Set(), uyeler: new Set(['odauye00001']), kapanis: null });
    const asilZaman = global.setTimeout;
    let kapanis = null;
    global.setTimeout = (fn, ms, ...a) => { if (ms === 30000) { kapanis = fn; return asilZaman(() => {}, 1); } return asilZaman(fn, ms, ...a); };
    try { S.araci.kapat(eski, 'ayni-kimlik', true); } finally { global.setTimeout = asilZaman; }
    if (!kapanis) { throw new Error('kapanis zamanlayicisi kurulmadi'); }
    // Sahibi yeniden bağlandı
    const s2 = sahteSoket('203.0.113.91');
    S.araci.kabulEt(s2, Buffer.alloc(0));
    const yeni = Array.from(S.araci.istemciler).find((x) => x.soket === s2);
    yeni.baglandi = true; yeni.ws = true; yeni.kimlik = 'digicbserver-odasahibi01'; yeni.iid = 'odasahibi01';
    S.araci.kimlikler.set(yeni.kimlik, yeni);
    kapanis();
    if (!S.araci.odalar.has('odasahibi01')) { throw new Error('sahibi bagliyken oda kapandi'); }
    // Sahibi gerçekten ayrıldıysa kapanır
    kapanis = null;
    global.setTimeout = (fn, ms, ...a) => { if (ms === 30000) { kapanis = fn; return asilZaman(() => {}, 1); } return asilZaman(fn, ms, ...a); };
    try { S.araci.kapat(yeni, 'soket-kapandi', false); } finally { global.setTimeout = asilZaman; }
    if (!kapanis) { throw new Error('ikinci kapanis zamanlayicisi kurulmadi'); }
    kapanis();
    if (S.araci.odalar.has('odasahibi01')) { throw new Error('sahibi yokken oda kapanmadi'); }
  });

  // Temizlik
  for (const c of acik) { c.kapat(); }
  for (const srv of kaynaklar) { srv.close(); }
  for (const a of [A, B, C, D, E]) {
    if (a.araci) { /* zamanlayıcılar unref'li */ }
  }

  let basarisiz = 0;
  for (const s of sonuc) {
    if (s.ok) {
      process.stdout.write(`PASS  ${s.ad}\n`);
    } else {
      basarisiz += 1;
      process.stdout.write(`FAIL  ${s.ad}\n      ${s.mesaj}\n`);
    }
  }
  process.stdout.write(`\n${sonuc.length - basarisiz}/${sonuc.length} gecti / passed\n`);
  if (process.env.CB_TEST_GUNLUK) {
    for (const { ad, kayit } of kayitlar) {
      process.stdout.write(`[${ad}] warn: ${kayit.warn.join(' | ')}\n`);
    }
  }
  process.exit(basarisiz ? 1 : 0);
}

main().catch((err) => {
  process.stderr.write(`cb-broker-test cokustu / crashed: ${err.stack || err.message}\n`);
  process.exit(2);
});
