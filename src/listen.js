'use strict';

/**
 * DVPX Reflector — canlı dinleme ucu / live listen endpoint (WebSocket)
 *
 * ══════════════════════════════════════════════════════════════════════════
 * NE YAPAR? Panel yöneticisinin TARAYICISINA, bir talkgroup'un sesini canlı
 * akıtır. Panelde bir grubun yanındaki ▶ düğmesi buraya bağlanır.
 *
 * TASARIM İLKELERİ (reflektörün geri kalanıyla aynı):
 *
 *   1. **Opus yükü ASLA açılmaz.** UDP'den gelen 20 ms'lik çerçeve, bit
 *      birebir WebSocket ikili çerçevesi olarak dinleyiciye yazılır. Çözme işi
 *      tarayıcıdadır (WebCodecs). Reflektörün ses işlemesi gerekmez.
 *   2. **BAĞIMLILIK YOKTUR.** WebSocket el sıkışması ve çerçeveleme burada
 *      elle yazılıdır (RFC 6455). `ws` paketi eklemek, npm install gerektirmeyen
 *      bir dağıtımı bozardı.
 *   3. **Yetkiyi PANEL verir.** Reflektör "bu kişi kim" bilmez; elinde yalnızca
 *      tek kullanımlık bir BİLET vardır ve onu kendi API token'ıyla panele
 *      sorar (reflector.php?action=listen_redeem). Panel hangi grubu
 *      dinleyebileceğini söyler.
 *   4. **Ses yolu bekletilmez.** Dinleyicinin soketi tıkanırsa (yavaş ağ)
 *      çerçeve ATILIR, kuyruğa alınmaz. Ses gerçek zamanlıdır; 3 saniye
 *      gecikmiş bir çerçevenin hiçbir değeri yoktur ve bellek şişirir.
 *   5. **Tek bir dinleyici hatası kimseyi etkilemez.** Her soket kendi
 *      try/catch'i içinde işlenir.
 *
 * DİNLEME YALNIZCA DİNLEMEDİR: bu soketten gelen ses KABUL EDİLMEZ. İstemciden
 * gelen ikili çerçeveler doğrudan atılır. Tarayıcıdan konuşma imkânı vermek,
 * kimliği panel oturumuna dayanan bir dinleyiciye DMR ID'siz yayın hakkı
 * vermek olurdu.
 *
 * TLS: `listen.tls` verilirse Node kendi HTTPS sunucusunu kurar (wss://).
 * Verilmezse düz HTTP dinler ve TLS'i öndeki vekil (nginx/Caddy) sonlandırır.
 * Panel HTTPS ise tarayıcı ws:// bağlantısını ENGELLER — ikisinden biri
 * ZORUNLUDUR; hangisi olduğunu işletmeci seçer.
 * ══════════════════════════════════════════════════════════════════════════
 */

const http = require('http');
const https = require('https');
const fs = require('fs');
const crypto = require('crypto');
const { URL } = require('url');

const { createLogger } = require('./logger');
const packet = require('./packet');

const log = createLogger('listen');

/** RFC 6455 el sıkışma sabiti. */
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

/** İstemciden gelebilecek en büyük mesaj (yalnızca küçük JSON ping'ler gelir). */
const MAX_ISTEMCI_MESAJ = 4096;

/** Soket tıkanma eşiği (bayt). Aşarsa o dinleyicinin çerçeveleri atılır. */
const TIKANMA_ESIGI = 64 * 1024;

/** El sıkışma + bilet doğrulama için verilen süre. */
const ELSIKISMA_MS = 10000;

/** İstemciden bu süre boyunca hiçbir şey gelmezse soket kapanır. */
const SESSIZLIK_MS = 90000;

/* ── WebSocket çerçeveleme / framing ─────────────────────────────────────── */

const OP = { DEVAM: 0x0, METIN: 0x1, IKILI: 0x2, KAPAT: 0x8, PING: 0x9, PONG: 0xa };

/**
 * Sunucudan istemciye çerçeve üretir (maskesiz — RFC 6455 sunucu tarafı
 * maskelemez).
 */
function cerceveYaz(opcode, payload) {
  const yuk = payload || Buffer.alloc(0);
  const n = yuk.length;

  let bas;
  if (n < 126) {
    bas = Buffer.alloc(2);
    bas[1] = n;
  } else if (n < 65536) {
    bas = Buffer.alloc(4);
    bas[1] = 126;
    bas.writeUInt16BE(n, 2);
  } else {
    bas = Buffer.alloc(10);
    bas[1] = 127;
    // 32 bit yeter (ses çerçevesi ~50 bayt); üst 4 bayt sıfır kalır.
    bas.writeUInt32BE(0, 2);
    bas.writeUInt32BE(n, 6);
  }
  bas[0] = 0x80 | opcode;          // FIN = 1
  return Buffer.concat([bas, yuk]);
}

/**
 * İstemciden gelen tamponu çözer.
 *
 * Yalnızca TEK PARÇALI (FIN=1) ve MASKELİ çerçeveleri kabul eder — tarayıcılar
 * her zaman böyle gönderir. Parçalı mesaj beklemiyoruz: bu uçtan gelen tek şey
 * küçük JSON ping'leridir.
 *
 * @returns {{cerceveler:Array<{op:number,data:Buffer}>, kalan:Buffer, hata:boolean}}
 */
function cerceveOku(buf) {
  const cerceveler = [];
  let ofs = 0;

  for (;;) {
    if (buf.length - ofs < 2) { break; }

    const b0 = buf[ofs];
    const b1 = buf[ofs + 1];
    const op = b0 & 0x0f;
    const maskeli = (b1 & 0x80) !== 0;
    let uzunluk = b1 & 0x7f;
    let bas = ofs + 2;

    if (uzunluk === 126) {
      if (buf.length - bas < 2) { break; }
      uzunluk = buf.readUInt16BE(bas);
      bas += 2;
    } else if (uzunluk === 127) {
      if (buf.length - bas < 8) { break; }
      // 64 bit uzunluk: üst yarı sıfır olmalı. Değilse istemci bize devasa bir
      // mesaj vaat ediyor demektir; soketi kapatıyoruz.
      if (buf.readUInt32BE(bas) !== 0) { return { cerceveler, kalan: buf, hata: true }; }
      uzunluk = buf.readUInt32BE(bas + 4);
      bas += 8;
    }

    // İstemci MASKELEMEK ZORUNDADIR (RFC 6455 §5.1).
    if (!maskeli) { return { cerceveler, kalan: buf, hata: true }; }
    if (uzunluk > MAX_ISTEMCI_MESAJ) { return { cerceveler, kalan: buf, hata: true }; }
    if (buf.length - bas < 4 + uzunluk) { break; }

    const maske = buf.subarray(bas, bas + 4);
    const veri = Buffer.allocUnsafe(uzunluk);
    for (let i = 0; i < uzunluk; i += 1) {
      veri[i] = buf[bas + 4 + i] ^ maske[i & 3];
    }

    cerceveler.push({ op, data: veri });
    ofs = bas + 4 + uzunluk;
  }

  return { cerceveler, kalan: buf.subarray(ofs), hata: false };
}

/* ══ Dinleyici ═════════════════════════════════════════════════════════════ */

let sonrakiId = 1;

class Dinleyici {
  constructor(socket, tg, admin, ozelMi) {
    this.id = sonrakiId++;
    this.socket = socket;
    this.tg = tg;
    this.admin = admin;
    this.ozelMi = ozelMi;
    this.tampon = Buffer.alloc(0);
    this.sonHareket = Date.now();
    this.kapali = false;
    this.atilan = 0;        // tıkanma yüzünden atılan ses çerçevesi
    this.gonderilen = 0;
  }

  get etiket() {
    return `#${this.id} ${this.admin || 'admin'} TG ${this.tg}`;
  }

  /** Ses çerçevesi (ham Opus). Soket tıkanmışsa ATILIR. */
  ses(opus) {
    if (this.kapali) { return; }
    if (this.socket.writableLength > TIKANMA_ESIGI) {
      this.atilan += 1;
      return;
    }
    this.yaz(cerceveYaz(OP.IKILI, opus));
    this.gonderilen += 1;
  }

  /** Üstveri (JSON). Ses değil; tıkanma eşiği uygulanmaz (küçüktür). */
  metin(obj) {
    if (this.kapali) { return; }
    this.yaz(cerceveYaz(OP.METIN, Buffer.from(JSON.stringify(obj), 'utf8')));
  }

  yaz(buf) {
    try {
      this.socket.write(buf);
    } catch (err) {
      this.kapat('write-error');
    }
  }

  kapat(neden, kod) {
    if (this.kapali) { return; }
    this.kapali = true;
    try {
      const k = Buffer.alloc(2);
      k.writeUInt16BE(kod || 1000, 0);
      this.socket.write(cerceveYaz(OP.KAPAT, k));
    } catch (err) { /* soket zaten gitmiş olabilir */ }
    try { this.socket.destroy(); } catch (err) { /* yok */ }
    log.debug(`listener closed ${this.etiket} (${neden}, ${this.gonderilen} frames, ${this.atilan} dropped)`);
  }
}

/* ══ Sunucu ════════════════════════════════════════════════════════════════ */

class ListenServer {
  /**
   * @param {object} cfg loadConfig() çıktısı
   * @param {import('./control').Control} control panel bağlantısı (bilet doğrulama)
   */
  constructor(cfg, control) {
    this.cfg = cfg;
    this.control = control;
    this.server = null;
    /** tgNumber -> Set<Dinleyici> */
    this.tgler = new Map();
    this.toplam = 0;
    this.supurTimer = null;

    this.stats = {
      accepted: 0,
      rejected: 0,
      frames: 0,
      dropped: 0,
      peak: 0,
    };
  }

  get acik() {
    return !!this.server;
  }

  get dinleyiciSayisi() {
    return this.toplam;
  }

  /**
   * Panelin ▶ düğmesine vereceği genel adres.
   *
   * Bunu PANEL DEĞİL REFLEKTÖR bildirir: sertifikanın hangi ana makine adına
   * yazıldığını, önde vekil olup olmadığını yalnızca işletmeci bilir.
   */
  get publicUrl() {
    return this.cfg.listen.publicUrl || '';
  }

  async start() {
    const c = this.cfg.listen;
    if (!c.enabled) {
      log.info('listen endpoint disabled (listen.enabled = false)');
      return;
    }

    /* TLS: sertifika dosyaları VERİLDİYSE Node kendi HTTPS sunucusunu kurar.
     * Dosya okunamazsa BAŞLATMIYORUZ ve nedenini yazıyoruz — düz HTTP'ye
     * sessizce düşmek, işletmeci "wss yapılandırdım" sanırken şifresiz bir uç
     * açmak olurdu. */
    if (c.tls && c.tls.cert && c.tls.key) {
      let cert;
      let key;
      try {
        cert = fs.readFileSync(c.tls.cert);
        key = fs.readFileSync(c.tls.key);
      } catch (err) {
        log.error(`listen: TLS sertifikasi okunamadi / cannot read TLS files: ${err.message}`);
        log.error('listen ucu KAPALI. Dosya yollarini duzeltip servisi yeniden baslatin.');
        return;
      }
      const secenek = { cert, key };
      if (c.tls.ca) {
        try { secenek.ca = fs.readFileSync(c.tls.ca); } catch (err) { /* zincir yoksa devam */ }
      }
      this.server = https.createServer(secenek);
    } else {
      this.server = http.createServer();
    }

    /* Düz HTTP isteklerine kısa bir açıklama: adresi tarayıcıya yapıştıran
     * işletmeci "bir şey çalışmıyor" değil, "burası WebSocket ucu" görsün. */
    this.server.on('request', (req, res) => {
      res.writeHead(426, { 'Content-Type': 'text/plain; charset=utf-8', 'Connection': 'close' });
      res.end('DVPX listen endpoint — WebSocket upgrade required.\n'
            + 'Bu adres DVPX panelindeki ▶ dugmesi tarafindan kullanilir.\n');
    });

    this.server.on('upgrade', (req, socket) => {
      this.upgrade(req, socket).catch((err) => {
        log.debug(`upgrade error: ${err.message}`);
        this.reddet(socket, 500, 'internal error');
      });
    });

    this.server.on('clientError', (err, socket) => {
      try { socket.destroy(); } catch (e) { /* yok */ }
    });

    await new Promise((resolve, reject) => {
      this.server.once('error', reject);
      this.server.listen(c.port, this.cfg.bindAddress, () => {
        this.server.removeListener('error', reject);
        resolve();
      });
    });

    const sema = (c.tls && c.tls.cert) ? 'wss' : 'ws';
    log.info(`listen endpoint on ${this.cfg.bindAddress}:${c.port} (${sema}, path ${c.path})`);
    if (this.publicUrl) {
      log.info(`listen public url: ${this.publicUrl}`);
    } else {
      log.warn('listen.publicUrl BOS: panel ▶ dugmesini gosteremez. '
             + 'config.json icine tarayicinin baglanacagi adresi yazin '
             + '(orn. wss://ref1.ornek.com:62072/dvpx-listen).');
    }

    // Sessiz kalan soketleri süpür. Ses tek yönlü aktığı için ölü bir soket
    // kendini belli etmez; ping/pong olmadan sonsuza dek açık kalırdı.
    this.supurTimer = setInterval(() => this.supur(), 15000);
    if (this.supurTimer.unref) { this.supurTimer.unref(); }
  }

  /* ── El sıkışma ──────────────────────────────────────────────────────── */

  async upgrade(req, socket) {
    const c = this.cfg.listen;

    socket.setTimeout(0);
    socket.setNoDelay(true);

    // El sıkışma + bilet doğrulama uzun sürerse soketi bırakıyoruz.
    const sure = setTimeout(() => {
      this.reddet(socket, 408, 'handshake timeout');
    }, ELSIKISMA_MS);

    const bitir = (fn) => { clearTimeout(sure); fn(); };

    if (String(req.headers.upgrade || '').toLowerCase() !== 'websocket') {
      return bitir(() => this.reddet(socket, 400, 'expected websocket upgrade'));
    }
    const anahtar = String(req.headers['sec-websocket-key'] || '');
    if (!anahtar) {
      return bitir(() => this.reddet(socket, 400, 'missing Sec-WebSocket-Key'));
    }

    let u;
    try {
      u = new URL(req.url, 'http://dvpx.local');
    } catch (err) {
      return bitir(() => this.reddet(socket, 400, 'bad url'));
    }
    if (u.pathname !== c.path) {
      return bitir(() => this.reddet(socket, 404, 'unknown path'));
    }

    /* ── Origin denetimi ───────────────────────────────────────────────────
     * Tarayıcı hangi sayfadan bağlandığını Origin ile bildirir. Beklenen
     * kaynak PANELİN kendisidir ve adresini zaten biliyoruz (dashboard.url).
     * Bu, biletin YERİNE geçen bir denetim DEĞİLDİR (Origin tarayıcı dışı bir
     * istemci tarafından uydurulabilir); amaç, yöneticinin tarayıcısında açılan
     * başka bir sayfanın bu ucu kullanmasını engellemektir.
     * ─────────────────────────────────────────────────────────────────── */
    const origin = String(req.headers.origin || '');
    if (!this.originGecerli(origin)) {
      this.stats.rejected += 1;
      log.warn(`listen: origin reddedildi / origin rejected: ${origin || '(bos)'}`);
      return bitir(() => this.reddet(socket, 403, 'origin not allowed'));
    }

    const bilet = String(u.searchParams.get('t') || '');
    const istenenTg = Number(u.searchParams.get('tg') || 0);
    if (!/^[0-9a-f]{64}$/.test(bilet)) {
      this.stats.rejected += 1;
      return bitir(() => this.reddet(socket, 400, 'bad ticket'));
    }

    // Kapasite: bilet doğrulamadan ÖNCE bakıyoruz. Dolu bir sunucuda bileti
    // harcamak, kullanıcının elindeki tek kullanımlık bileti boşa yakardı.
    if (this.toplam >= c.maxListeners) {
      this.stats.rejected += 1;
      log.warn(`listen: kapasite dolu (${this.toplam}/${c.maxListeners})`);
      return bitir(() => this.reddet(socket, 503, 'listener limit reached'));
    }

    /* ── Bileti panele sor ─────────────────────────────────────────────── */
    let yanit;
    try {
      yanit = await this.control.redeemListenTicket(bilet);
    } catch (err) {
      this.stats.rejected += 1;
      log.warn(`listen: bilet dogrulanamadi / ticket check failed: ${err.message}`);
      // 1011 = sunucu tarafı hata. İstemci "tekrar dene" diyebilir.
      return bitir(() => this.reddet(socket, 503, 'ticket verification failed'));
    }

    if (!yanit || !yanit.ok) {
      this.stats.rejected += 1;
      log.warn(`listen: bilet reddedildi / ticket rejected (${(yanit && yanit.error) || 'unknown'})`);
      return bitir(() => this.reddet(socket, 403, 'ticket rejected'));
    }

    const tg = Number(yanit.tg) || 0;

    /* Adres çubuğundaki `tg` ile PANELİN söylediği grup aynı olmalı. Farklıysa
     * istemci başka bir grubun sesini istiyor demektir; panelin dediği kazanır
     * ama isteği reddetmek daha dürüsttür: kullanıcı yanlış grubu dinlediğini
     * fark etmeyebilirdi. */
    if (istenenTg > 0 && istenenTg !== tg) {
      this.stats.rejected += 1;
      return bitir(() => this.reddet(socket, 403, 'ticket/tg mismatch'));
    }

    /* Grup YEREL politikada geçerli mi? Panel de denetliyor, ama reflektörün
     * elindeki politika daha tazedir (ör. TG saniyeler önce kapatıldı). */
    const tgBilgi = this.control.talkgroups.get(tg);
    if (!tgBilgi || !tgBilgi.isActive) {
      this.stats.rejected += 1;
      return bitir(() => this.reddet(socket, 403, 'talkgroup unavailable'));
    }

    const perTg = this.tgler.get(tg);
    if (perTg && perTg.size >= c.maxPerTalkgroup) {
      this.stats.rejected += 1;
      return bitir(() => this.reddet(socket, 503, 'talkgroup listener limit reached'));
    }

    /* ── El sıkışmayı tamamla ──────────────────────────────────────────── */
    const kabul = crypto.createHash('sha1').update(anahtar + WS_GUID).digest('base64');
    const basliklar = [
      'HTTP/1.1 101 Switching Protocols',
      'Upgrade: websocket',
      'Connection: Upgrade',
      `Sec-WebSocket-Accept: ${kabul}`,
      '', '',
    ].join('\r\n');

    clearTimeout(sure);
    try {
      socket.write(basliklar);
    } catch (err) {
      try { socket.destroy(); } catch (e) { /* yok */ }
      return;
    }

    const d = new Dinleyici(socket, tg, String(yanit.admin || ''), !!yanit.private);
    this.ekle(d);

    socket.on('data', (parca) => this.veri(d, parca));
    socket.on('error', () => this.sil(d, 'socket-error'));
    socket.on('close', () => this.sil(d, 'socket-close'));

    d.metin({
      t: 'hello',
      tg,
      name: tgBilgi.name || '',
      server: this.cfg.serverName,
      // Ses parametreleri: tarayıcı çözücüyü buna göre kurar. Sabit olsalar da
      // bildiriyoruz; ileride değişirlerse istemci uyum sağlayabilir.
      codec: 'opus',
      sampleRate: 8000,
      frameMs: 20,
    });

    this.stats.accepted += 1;
    log.info(`listener joined ${d.etiket}${d.ozelMi ? ' (private)' : ''} — ${this.toplam} total`);
    return undefined;
  }

  /** Panelin adresinden beklenen Origin'i türetir. */
  originGecerli(origin) {
    const izin = this.cfg.listen.allowedOrigins;

    // '*' = denetimi kapat (kapalı ağ / hata ayıklama). Bilinçli bir seçimdir.
    if (izin.indexOf('*') !== -1) { return true; }

    // Elle liste verilmişse o kazanır.
    if (izin.length) { return izin.indexOf(origin) !== -1; }

    // Verilmemişse panelin adresinden türet: ▶ düğmesi zaten oradan gelir.
    try {
      const p = new URL(this.cfg.dashboard.url);
      return origin === `${p.protocol}//${p.host}`;
    } catch (err) {
      // Panel adresi çözümlenemiyorsa Origin denetimi YAPILAMAZ. Bileti tek
      // kapı olarak bırakıyoruz; denetimi "her şeyi reddet"e çevirmek özelliği
      // sessizce çalışmaz hâle getirirdi.
      return true;
    }
  }

  reddet(socket, kod, mesaj) {
    const metinler = {
      400: 'Bad Request', 403: 'Forbidden', 404: 'Not Found',
      408: 'Request Timeout', 426: 'Upgrade Required',
      500: 'Internal Server Error', 503: 'Service Unavailable',
    };
    try {
      socket.write(
        `HTTP/1.1 ${kod} ${metinler[kod] || 'Error'}\r\n`
        + 'Content-Type: text/plain; charset=utf-8\r\n'
        + 'Connection: close\r\n\r\n'
        + `${mesaj}\n`
      );
    } catch (err) { /* yok */ }
    try { socket.destroy(); } catch (err) { /* yok */ }
  }

  /* ── Kayıt defteri ───────────────────────────────────────────────────── */

  ekle(d) {
    let set = this.tgler.get(d.tg);
    if (!set) {
      set = new Set();
      this.tgler.set(d.tg, set);
    }
    set.add(d);
    this.toplam += 1;
    if (this.toplam > this.stats.peak) { this.stats.peak = this.toplam; }
  }

  sil(d, neden) {
    const set = this.tgler.get(d.tg);
    if (set && set.delete(d)) {
      this.toplam -= 1;
      if (!set.size) { this.tgler.delete(d.tg); }
    }
    d.kapat(neden);
  }

  /* ── İstemciden gelen ─────────────────────────────────────────────────── */

  veri(d, parca) {
    d.sonHareket = Date.now();

    // Tampon sınırı: istemci hiç çerçeve tamamlamadan veri akıtıyorsa kes.
    if (d.tampon.length + parca.length > MAX_ISTEMCI_MESAJ * 4) {
      this.sil(d, 'client-flood');
      return;
    }
    d.tampon = d.tampon.length ? Buffer.concat([d.tampon, parca]) : parca;

    const { cerceveler, kalan, hata } = cerceveOku(d.tampon);
    if (hata) {
      this.sil(d, 'protocol-error');
      return;
    }
    d.tampon = kalan;

    for (const c of cerceveler) {
      if (c.op === OP.KAPAT) {
        this.sil(d, 'client-close');
        return;
      }
      if (c.op === OP.PING) {
        d.yaz(cerceveYaz(OP.PONG, c.data));
        continue;
      }
      // METİN (istemci ping'i) ve PONG: hareket damgası yukarıda tazelendi,
      // başka bir işlem gerekmez.
      //
      // İKİLİ çerçeve GELMEMESİ gerekir ve gelse de ATILIR: bu uç tek yönlüdür,
      // dinleyici konuşamaz (bkz. dosya başlığı).
    }
  }

  supur() {
    const simdi = Date.now();
    for (const set of Array.from(this.tgler.values())) {
      for (const d of Array.from(set)) {
        if (simdi - d.sonHareket > SESSIZLIK_MS) {
          this.sil(d, 'idle');
          continue;
        }
        // Canlılık yoklaması: istemci pong'la ya da kendi ping'iyle yanıtlar.
        d.yaz(cerceveYaz(OP.PING, Buffer.alloc(0)));
      }
    }
  }

  /* ══ Ses dağıtımı (udp-server buradan besler) ═══════════════════════════ */

  /** O grubu dinleyen var mı? Yoksa çağıran taraf hiç iş yapmaz. */
  dinleyenVar(tg) {
    const set = this.tgler.get(Number(tg));
    return !!(set && set.size);
  }

  /**
   * Bir DVPX paketini o grubun dinleyicilerine dağıtır.
   *
   * VOICE  → ham Opus yükü ikili çerçeve olarak
   * PTT_ON → {"t":"start"} üstverisi (kim konuşuyor)
   * PTT_OFF→ {"t":"stop"}
   *
   * @param {object} header ayrıştırılmış DVPX başlığı
   * @param {Buffer} msg    ham paket (yük buradan dilimlenir)
   * @param {string} callsign varsa konuşanın çağrı işareti
   */
  dagit(header, msg, callsign) {
    const set = this.tgler.get(Number(header.targetId));
    if (!set || !set.size) { return; }

    try {
      if (header.packetType === packet.PACKET_TYPE.VOICE) {
        const yuk = packet.payloadSlice(msg);
        if (!yuk.length) { return; }
        for (const d of set) {
          d.ses(yuk);
        }
        this.stats.frames += 1;
        return;
      }

      if (header.packetType === packet.PACKET_TYPE.PTT_ON) {
        for (const d of set) {
          d.metin({ t: 'start', src: header.sourceId, cs: callsign || '' });
        }
        return;
      }

      if (header.packetType === packet.PACKET_TYPE.PTT_OFF) {
        for (const d of set) {
          d.metin({ t: 'stop', src: header.sourceId });
        }
      }
    } catch (err) {
      // Tek bir dağıtım hatası ses yolunu düşürmez.
      log.debug(`fanout error: ${err.message}`);
    }
  }

  /** Panele bildirilecek özet (istatistik logu için). */
  ozet() {
    return `listeners=${this.toplam} peak=${this.stats.peak} `
         + `accepted=${this.stats.accepted} rejected=${this.stats.rejected} `
         + `frames=${this.stats.frames}`;
  }

  async close() {
    if (this.supurTimer) {
      clearInterval(this.supurTimer);
      this.supurTimer = null;
    }
    for (const set of Array.from(this.tgler.values())) {
      for (const d of Array.from(set)) {
        d.metin({ t: 'bye', msg: 'reflector shutting down' });
        this.sil(d, 'shutdown');
      }
    }
    this.tgler.clear();
    this.toplam = 0;

    if (!this.server) { return; }
    await new Promise((resolve) => {
      try {
        this.server.close(() => resolve());
      } catch (err) {
        resolve();
      }
      setTimeout(resolve, 1000);
    });
    this.server = null;
    log.info('listen endpoint closed');
  }
}

module.exports = { ListenServer, cerceveYaz, cerceveOku };
