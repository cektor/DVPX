/**
 * DVPX Reflektor — ACIL DURUM UYARISI ve YAYIN KILIDI sinamasi
 *
 *     node tools/acil-uyari-testi.js
 *
 * Ag, panel ya da ses gerekmez: gercek UdpServer sinifi sahte oturum/soket ile
 * surulur ve alti davranis dogrulanir:
 *
 *   1. Kilitli TG'ye yetkisiz istasyon yayin yapamaz
 *   2. Yetkili anons hem kendi grubuna gider hem hedeflere kopyalanir
 *   3. Uyari penceresi acikken hedef gruplarda baskasi konusamaz
 *   4. Pencere kapaninca hedef gruplar normale doner
 *   5. Yayin bitince hedeflere PTT_OFF gider (akis kapansin)
 *   6. Uyari kapaliyken hicbir kopya uretilmez
 *   7. Acil grubu ZATEN dinleyen kisiye uyari kopyasi gitmez (cift akis olmaz)
 *
 * Ses yolundaki en kritik kodu degistirdiginizde BU TESTI CALISTIRIN.
 */
const { UdpServer } = require('../src/udp-server');
const packet = require('../src/packet');

const gonderilen = [];   // {tg, tip, port}
const oturumlar = {
  90112: [{ dmrId: 5551, udpPort: 1001, udpAddress: '1.1.1.1', registered: true, subscriptions: new Set([90112]) }],
  51:    [{ dmrId: 7771, udpPort: 1051, udpAddress: '1.1.1.1', registered: true, subscriptions: new Set([51]) },
          // Hem acil grubu hem TG 51'i dinleyen kisi: uyari kopyasi ALMAMALI.
          { dmrId: 6661, udpPort: 1061, udpAddress: '1.1.1.1', registered: true, subscriptions: new Set([51, 90112]) }],
  52:    [{ dmrId: 8881, udpPort: 1052, udpAddress: '1.1.1.1', registered: true, subscriptions: new Set([52]) }],
};
const sessions = {
  subscribersOf: (tg) => new Set(oturumlar[tg] || []),
  byDmrId: () => null, byBaseDmrId: () => null,
};
const db = {
  talkgroups: new Map([[90112, { isActive: true, isPrivate: false, txLocked: true }],
                       [51, { isActive: true, isPrivate: false, txLocked: false }],
                       [52, { isActive: true, isPrivate: false, txLocked: false }]]),
  emergency: { enabled: true, tg: 90112, seconds: 2, targets: [51, 52] },
  mayTransmit: (dmr, tg) => (tg === 90112 ? Math.floor(dmr / 100) === 9011200 || dmr === 9011200 : true),
  beginCall: async () => 1, endCall: async () => {}, dropCall: async () => {},
};
const cfg = { limits: { packetsPerSecond: 100, maxPayloadBytes: 400 }, peers: { enabled: false } };

const udp = new UdpServer(cfg, db, sessions);
udp.socket = { send: (buf, port, addr, cb) => { 
  const tg = buf.readUInt32BE(8), tip = buf.readUInt8(3);
  gonderilen.push({ tg, tip, port }); if (cb) cb(null);
} };

const anons = { dmrId: 9011200, label: 'AFAD/9011200', subscriptions: new Set([90112]),
                packetsForwarded: 0, txActive: false, txFrames: 0, txLogPromise: null };
// Gonderen de TG'nin abonesidir (reflektor `subs.size < 2` ile erken cikar).
oturumlar[90112].push(anons);
const yabanci = { dmrId: 7771, label: 'X/7771', subscriptions: new Set([51]),
                  packetsForwarded: 0, txActive: false, txFrames: 0, txLogPromise: null };
oturumlar[51].push(yabanci);   // konusan da grubun abonesidir

const kur = (tip, src, dst, seq = 0) => {
  const msg = packet.build({ callType: 0, packetType: tip, sourceId: src, targetId: dst,
                             seqNum: seq, payload: tip === 0 ? Buffer.alloc(35, 7) : Buffer.alloc(0) });
  return { msg, header: { callType: 0, packetType: tip, sourceId: src, targetId: dst, seqNum: seq } };
};
const gecti = (a, b) => (a === b ? 'GECTI' : `KALDI (${a} != ${b})`);

// 1) Yayin kilidi: yetkisiz istasyon acil TG'ye konusamaz
gonderilen.length = 0;
const yetkisiz = { ...anons, dmrId: 7771, label: 'X/7771', subscriptions: new Set([90112]) };
let p = kur(1, 7771, 90112); udp.forwardTalkgroup(p.msg, yetkisiz, p.header);
p = kur(0, 7771, 90112, 1);  udp.forwardTalkgroup(p.msg, yetkisiz, p.header);
console.log('1) Kilitli TG, yetkisiz kaynak    :', gecti(gonderilen.length, 0), `| txDenied=${udp.stats.txDenied}`);

// 2) Yetkili anons: hem 90112 abonesine gider hem 51/52'ye uyari kopyasi
gonderilen.length = 0;
p = kur(1, 9011200, 90112); udp.forwardTalkgroup(p.msg, anons, p.header);
for (let i = 0; i < 10; i++) { p = kur(0, 9011200, 90112, i); udp.forwardTalkgroup(p.msg, anons, p.header); }
const acil = gonderilen.filter(g => g.tg === 90112).length;
const u51 = gonderilen.filter(g => g.tg === 51).length;
const u52 = gonderilen.filter(g => g.tg === 52).length;
console.log('2) Acil yayin → 90112 abonesine   :', gecti(acil, 11), '(1 PTT_ON + 10 ses)');
console.log('   Uyari kopyasi TG 51 / TG 52    :', u51 === 11 && u52 === 11 ? 'GECTI' : `KALDI (${u51}/${u52})`, '(1 PTT_ON + 10 ses)');

// 3) Uyari penceresi acikken TG 51'de baskasi konusamaz
gonderilen.length = 0;
p = kur(0, 7771, 51, 3); udp.forwardTalkgroup(p.msg, yabanci, p.header);
console.log('3) Uyari sirasinda TG 51 susturma :', gecti(gonderilen.length, 0), `| preempted=${udp.stats.alertPreempted}`);

// 4) Pencere kapaninca TG 51 normale doner
udp.acil.bitis = Date.now() - 1;
gonderilen.length = 0;
p = kur(0, 7771, 51, 4); udp.forwardTalkgroup(p.msg, yabanci, p.header);
// Pencere kapanirken hedeflere PTT_OFF gider (akis kapansin), ardindan
// yabancinin sesi normal sekilde iletilir: toplam 2 gonderim beklenir.
const off = gonderilen.filter(g => g.tip === 2).length;
const ses = gonderilen.filter(g => g.tip === 0).length;
// Kapanista IKI hedefe de PTT_OFF gider (51 ve 52), ardindan yabancinin sesi
// TG 51 abonesine normal sekilde iletilir.
// TG 51'in iki abonesi var (biri ayrica 90112'yi de dinliyor); ses ikisine de
// gider — uyari penceresi kapandigi icin artik kisitlama yok.
console.log('4) Pencere bitince TG 51 serbest  :', off === 2 && ses === 2 ? 'GECTI' : `KALDI (off=${off} ses=${ses})`);

// 5) PTT_OFF hedeflere de gider (akis kapansin)
gonderilen.length = 0;
p = kur(1, 9011200, 90112); udp.forwardTalkgroup(p.msg, anons, p.header);
gonderilen.length = 0;
p = kur(2, 9011200, 90112, 99); udp.forwardTalkgroup(p.msg, anons, p.header);
const off51 = gonderilen.filter(g => g.tg === 51 && g.tip === 2).length;
console.log('5) PTT_OFF kopyasi TG 51'.padEnd(34), ':', gecti(off51, 1));

// 6) Uyari kapaliyken hicbir kopya cikmaz
db.emergency.enabled = false;
gonderilen.length = 0;
p = kur(1, 9011200, 90112); udp.forwardTalkgroup(p.msg, anons, p.header);
p = kur(0, 9011200, 90112, 1); udp.forwardTalkgroup(p.msg, anons, p.header);
console.log('6) Uyari kapali → kopya yok       :', gecti(gonderilen.filter(g => g.tg !== 90112).length, 0));

// 7) Acil grubu zaten dinleyen kisiye uyari kopyasi gitmez
udp.acil = { bitis: 0, kaynakId: 0, hedefler: [], seq: 0, acikMi: false };
db.emergency.enabled = true;
gonderilen.length = 0;
p = kur(1, 9011200, 90112); udp.forwardTalkgroup(p.msg, anons, p.header);
for (let i = 0; i < 5; i++) { p = kur(0, 9011200, 90112, i); udp.forwardTalkgroup(p.msg, anons, p.header); }
const cift = gonderilen.filter(g => g.port === 1061).length;   // 90112 + 51 abonesi
const tek  = gonderilen.filter(g => g.port === 1051).length;   // yalniz 51 abonesi
console.log('7) Cift aboneye uyari kopyasi yok :', cift === 0 && tek === 6 ? 'GECTI' : `KALDI (cift=${cift} tek=${tek})`);
