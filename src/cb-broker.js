'use strict';

/**
 * DVPX Reflector — CB (Halk Bandı) MQTT aracısı / CB (citizens band) MQTT broker
 *
 * ══════════════════════════════════════════════════════════════════════════
 * NE YAPAR? CB uygulamalarının (Digi CB sunucu protokolü, bkz. CB_PROTOKOL.md) kendi
 * MQTT 3.1.1 sunucusu yerine bu reflektörün aracısını kullanabilmesi için
 * WebSocket üzerinden MQTT sunar. Yeni bir port AÇMAZ: DVPX sinyalleşme portu
 * (cfg.tcpPort, 62070) üzerinde iki protokolü ayırt eder.
 *
 * DEMULTIPLEXER (aynı port, üç yol):
 *   • İlk baytlar "GET " → CB: WebSocket el sıkışması + MQTT.
 *   • İlk bayt 0x16 (TLS ClientHello) → YALNIZCA cfg.cb.tls=true ve sertifika
 *     (cb.tlsCert/tlsKey veya listen.tls) varsa TLS'e sarılır; şifre çözülmüş
 *     akış yukarıdaki kurallarla yeniden okunur. Aksi halde bağlantı kesilir.
 *     Varsayılan: TLS KAPALI, CB düz ws:// (şifresiz) çalışır.
 *   • Diğer her şey → DVPX. Orijinal 'connection' dinleyicileri AYNEN çağrılır;
 *     okunan baytlar socket.unshift() ile geri konur, DVPX hiçbir şeyi
 *     fark etmez. Sniff 5 sn içinde 4 bayt getirmezse de DVPX'e verilir.
 *
 * TASARIM İLKELERİ:
 *   1. BAĞIMLILIK YOKTUR. Yalnızca Node'un yerleşik modülleri (net, tls,
 *      crypto, fs). WebSocket (RFC 6455) ve MQTT 3.1.1 elle yazılmıştır.
 *   2. DVPX davranışı DEĞİŞMEZ. Sniff hatası/zaman aşımı DVPX'i etkilemez;
 *      CB TLS'i yüklenemezse yalnızca CB'nin TLS yolu kapanır, düz yol çalışır.
 *   3. Hiçbir işleyici istisna fırlatmaz. Bir istemcinin hatası yalnızca o
 *      istemciyi düşürür.
 *   4. Ses yolu bekletilmez. Tıkanmış bir istemcinin QoS0 ses çerçevesi atılır.
 *
 * SINIRLAR / LİMİTLER:
 *   • En fazla cb.maxClients (500) eşzamanlı CB istemcisi.
 *   • WebSocket çerçevesi en fazla 64 KB; MQTT paketi en fazla 64 KB.
 *   • İstemci başına 200 abonelik; fazlası SUBACK'te 0x80 ile reddedilir.
 *   • İstemci başına saniyede 120 PUBLISH; fazlası düşürülür (QoS1 ise yine
 *     PUBACK gönderilir ki istemci sonsuza dek yeniden denemesin).
 *   • Yazma tamponu 256 KB'ı aşan istemciye giden digicbserver/a/ (ses) çerçeveleri
 *     atılır.
 *   • Tutulan (retained) mesajlar 15 dakika sonra kendiliğinden düşer
 *     (bayat presence). Toplam en fazla 10 000 kayıt; yalnız presence (p, q) ve yol durumu (y)
 *     konuları, en çok 8 KB yük tutulur.
 *   • Bir adresten en fazla cb.maxPerIp (100) bağlantı, 20 tamamlanmamış bağlantı (loopback hariç).
 *   • Yazma tamponu 4 MB'ı aşan (okumayan) istemci düşürülür.
 *   • Keepalive istemeyen (0) istemci 120 sn keepalive istemiş sayılır.
 *   • Yayın, abone dizininden yalnız o konunun abonelerine dağıtılır (bağlı istemci sayısından bağımsız).
 *   • Seyrek presence: "digicbserver/k/1" konusuna abone olan istemciye broker aynı konudan {"ttl":900}
 *     yanıtını verir ve o istemciye DEĞİŞMEYEN presence tazelemelerini iletmez (değişiklik, ayrılış ve
 *     en geç 10 dakikada bir tam kopya gider). Abone olmayan istemciler her tazelemeyi eskisi gibi alır.
 *     Bağlantısı kapanan istemcinin tutulan presence'ı vasiyeti olmasa da broker tarafından silinir.
 *   • Keepalive: 1,5 × keepalive süresince hiçbir MQTT paketi gelmezse
 *     istemci "kopmuş" sayılır ve will yayınlanır.
 *
 * BİLİNÇLİ SADELEŞTİRMELER (MQTT 3.1.1 alt kümesi):
 *   • Giden QoS1 mesajlar QoS0 olarak gönderilir (min(yayın, abonelik) hesabı
 *     yapılır ama 1 → 0 indirgenir). Ses zaten QoS0'dır; presence'ı alıcı
 *     yalnızca tazeleme olarak kullanır. Gerekirse PUBLISH takibi eklenir.
 *   • QoS2 desteklenmez: QoS2 yayın gelirse bağlantı protokol hatasıyla kapatılır.
 *   • Oturumlar kalıcı değildir: cleanSession=0 istense bile session-present
 *     her zaman 0 döner, abonelikler yeniden bağlanmada yeniden kurulur.
 *   • Canlı çeviri metni "digicbserver/t/<kanal>/<gönderen>": yalnız sesi az önce o kanal + modda iletilen istemciden,
 *     yayın başına bir kez, yalnız kendi kimliğiyle; susturma, kanal engeli ve kanal kısıtlaması sesteki gibi uygulanır.
 *     Saklanmaz, günlüğe metin yazılmaz.
 *   • Digi CB etkileşimleri "digicbserver/e/<hedef>/<gönderen>" yalnız gönderenin kendi kimliğiyle
 *     (istemci kimliği "digicbserver-<kurulum>"), en çok 512 bayt ve saniyede bir iletilir.
 *   • Yalnızca "digicbserver/" öneki altındaki konular iletilir. Diğer konular yok
 *     sayılır; "digicbserver" dışındaki düz abonelikler SUBACK'te 0x80 alır.
 *
 * KİMLİK — YALNIZ Digi CB ve Digi Voice bağlanır:
 *   kullanıcı "digicbserver", istemci kimliği "digicbserver-<kurulum>",
 *   parola "dcbs1.<uygulama>.<HMAC-SHA256(cb.appKeys[uygulama], istemci kimliği) küçük hex>"
 *   (uygulama: "dcb" Digi CB, "dv" Digi Voice). İmza kuruluma bağlıdır; kötüye kullanılan kurulum
 *   web panelinden engellenir. Anahtarlar YALNIZ sunucunun config.json'ındadır (depoya girmez).
 * GEÇİŞ (varsayılan KAPALI): cb.legacy=true (ya da cb.legacyUntil) verilirse eski sürümler eski ortak parola
 *   (cb.user / cb.password, varsayılan dvcb / dvcb-27MHz) ve eski konu önekiyle cb.legacyUntil (ISO tarih)
 *   gelene kadar bağlanır; broker iki öneki birbirine çevirir. Tarih gelince bağlı eski sürümler düşürülür,
 *   yenileri rc 5 alır. Ortak parola kimliği kanıtlamadığından eski sürüm imzalı bir kurulumun kimliğini
 *   kullanamaz, başka adresten etkin bir eski bağlantıyı da devralamaz (bkz. CONNECT).
 *
 * YÖNETİM (Digi CB web eşitlemesi, isteğe bağlı — cb.webSync {url, token, intervalMs}):
 *   Birkaç saniyede bir web'deki api/broker-sync.php'ye bağlı istemciler (kurulum
 *   kimliği, takma ad, gerçek IP, kanal, TX) bildirilir; yanıtla gelen komutlar uygulanır:
 *   • msg: kişiye özel mesaj bekleyen istemci "digicbserver/x/<kurulum>" ile dürtülür.
 *   • rename: yönetici/moderatör takma adı uzaktan değiştirdi (Digi Voice CB vb.): istemciye kendi
 *     "digicbserver/x/<kurulum>" konusundan "n:<YENİ AD>" gönderilir; teslim edilen sonraki eşitlemede
 *     "rename_done" ile bildirilir (web kuyruktan siler). Uygulama adı kaydeder, presence'ı yeniler.
 *   • kick: istemci düşürülür.  • unlatch: o anki yayını kesilir (ses çerçeveleri, istemci
 *     1,5 sn susana kadar atılır).  • blocks: engelli kurulum / IP bağlanamaz, engelli ad düşer.
 *   • protected/admins: korumalı (yönetici) ad yalnız geçerli yönetici anahtarıyla kullanılır.
 *     Yönetici uygulaması MQTT parolasını "<cb.password>|<anahtar>" olarak gönderir; düz
 *     parola da kabul edilir (diğer istemciler etkilenmez). Yöneticinin istemci kimliği ve
 *     konuları başka bir bağlantıdan kullanılamaz.
 *   • mod_protected/mods: MODERATÖR (Digi CB web moderatörü, uygulama içi). Adı yönetici adı gibi korunur
 *     (yalnız kendi anahtarıyla). "digicbserver/x" dürtmesi yalnız izinli türde ('k': kick/block, 'u': unlatch,
 *     'm': message) ve yalnız normal kullanıcıya (yöneticiye / başka moderatöre değil). Moderatörde
 *     üstüne konuş ve özel oda YOKTUR. Kimliği ve konuları başka bağlantıdan kullanılamaz.
 *   • mutes ({"<kurulum>": bitiş unix sn | 0 = süresiz}): SUSTURMA. Kişi bağlı kalır, dinler, PTT'ye basar; ama sesi
 *     (SSTV dahil), canlı çeviri metni (digicbserver/t/) ve Digi CB etkileşimleri (digicbserver/e/) SESSİZCE atılır, kanal kilidini almaz. Presence'ındaki
 *     tx/sst/ovr/brk diğer abonelere gizlenir (kendisine aslı gider): kimse onu "yayında" görmez, kendisi de bir şey fark etmez.
 *     Yönetici / moderatör susturulamaz. Hiçbir dürtme gönderilmez.
 *   • chopen (5 dizgi, mod sırası FM, AM, USB, LSB, CW; her biri 1-999 karakter): KANALLAR. n. karakter n. kanaldır: '1' açık,
 *     '0' kapalı (sesi iletilmez, yönetici muaf), '2' silinmiş (yönetici dahil kimsenin sesi iletilmez). Dizgiden sonraki
 *     numaralar o modda yoktur, silinmiş gibidir. Liste digicbserver/k/2 yükünde "k" olarak dağıtılır.
 *   • chlocks ([[kanal 1-999, mod 0-4 (FM, AM, USB, LSB, CW), bayrak], …]): KANAL KISITLAMASI. Bayrak bitleri:
 *     1 = TX'e kapalı (o kanal + modda ses kabul edilmez; gönderene 'u' dürtmesi gider, mandalı düşer),
 *     2 = RX'e kapalı (o kanal + moddaki ses yalnız yöneticilere iletilir),
 *     4 = AFAD anonsu muaf (anons kimliği kapalı kanalda da konuşur ve herkese iletilir).
 *   • mods[].s ([[kanal, mod], …]): KANAL MODERATÖRÜ — "digicbserver/x" dürtmesi ve üstüne konuş yalnız hedef / kanal bu
 *     kanal + modlardaysa geçerlidir. Alan yoksa moderatör bütün kanallarda yetkilidir.
 *   • chbans ({"<kurulum>": [[kanal, mod, tür, bitiş unix sn | 0], …]}): KANAL ENGELİ, yalnız o kanal + modda.
 *     tür 1 = susturma (sesi sessizce atılır, bildirilmez) · 2 = engel (konuşamaz ve duymaz; kısıt listesi
 *     "digicbserver/k/2" bu kişiye engelli kanalları TX + RX kapalı gösterir). Yönetici / moderatör / anons muaf.
 *     İstek gövdesinde feat:["chban"] bu desteği bildirir; talkover:[…] moderatörün kestiği yayınları işlem kaydına yollar.
 *     Mod, ses paketinin [1]. baytından okunur. Yönetici (korumalı ad) her ikisinden muaftır; moderatör değildir.
 *     Özel odalara uygulanmaz. Liste "digicbserver/k/2" konusuna abone olan istemciye {"l":[[kanal,mod,bayrak],…]}
 *     olarak hemen, sonra her değişiklikte gönderilir (uygulama PTT'yi kendisi engeller, kullanıcıya gösterir).
 *     Alan yoksa (eski web) önceki liste korunur.
 *   • chnotice ({auto, min, special:[[kanal, mod, "call"|"emergency"|"road"], …], avoid:[kanal…], send:[{ch, md, all}]}):
 *     KANAL UYARISI. Özel kanalda (çağrı / acil / yol) uzun görüşme yapanlara "başka kanala geçin" bildirimi. Broker her
 *     kanal + modda konuşanları (son 5 dk) ve aralıksız görüşmenin süresini izler (30 sn'den uzun sessizlik görüşmeyi
 *     bitirir). `send`: yönetici / moderatör elle istedi (aynı kanal + moda 15 sn'de bir). `auto` açıksa özel kanalda
 *     görüşme `min` dakikayı geçince broker kendisi gönderir (aynı kanal + moda 10 dk'da bir). Bildirim yalnız o kanalda
 *     duran ve son 5 dk'da o kanal + modda konuşmuş istemcilere gider (`all`: o kanal + modda duran herkese); yönetici
 *     ve anons kimliği hariç. Konu "digicbserver/n/<kurulum>" (yalnız broker yayınlar, yalnız abone olana gider), yük
 *     {"t":tür,"ch":kanal,"md":mod,"to":önerilen boş kanal}; `to` yoksa öneri yok. Önerilen kanal: aynı modda en yakın;
 *     özel, DIGI (SSTV), `avoid` (geçit) ve kısıtlı kanallar ile son 5 dk'da konuşulan kanallar önerilmez; önce kimsenin
 *     durmadığı kanal aranır. Gönderilenler sonraki eşitlemede web'e `chnotice_done` ile bildirilir (günlük).
 *     Özel odalara uygulanmaz. Alan yoksa (eski web) önceki ayar korunur.
 *   Web'e ulaşılamazsa son bilinen durum geçerli kalır; DVPX hiçbir şekilde etkilenmez.
 *
 * KANAL KİLİDİ (konuşanın üstüne basılamaz — hangi uygulama olursa olsun):
 *   Bir kanalda (digicbserver/a/<kanal>/…) ses gönderen ilk istemci kanalı tutar; o konuşurken başka
 *   istemciden gelen ses çerçeveleri abonelere İLETİLMEZ. Konuşan 600 ms susunca kanal boşalır.
 *   Uygulama kendi içinde PTT'yi engellemese bile (ör. başka CB istemcileri) kimse üstüne basamaz.
 *   Tek istisna: presence'ta "brk" (Break, break) bildiren istemcinin kısa bipi 2,5 sn içinde geçer
 *   (konuşanı kesmez, kilidi almaz).
 *   SSTV resmi: presence'ında "sst":true (ve "tx":true) bildiren istemcinin SSTV kanallarındaki
 *   (DIGI 06, 07, 24, 25, 52, 53, 76, 77) sesi kilide katılmaz: kilidi ne alır ne ona takılır. Böylece
 *   "SSTV sinyali almak istemiyorum" diyen Digi CB kullanıcıları resim sürerken konuşabilir, resim de kesilmez.
 *   Yönetici ÜSTÜNE KONUŞ: presence'ında "ovr":true bildiren DOĞRULANMIŞ yönetici meşgul kanalda
 *   konuşursa kilidi alır; o an konuşan mandaldan düşürülür (sesi atılır, uygulamasına 'u' dürtmesi
 *   gider). Konuşan da yöneticiyse (korumalı ad) kesilmez. Web'den "talkover" izni verilmiş MODERATÖR de
 *   üstüne konuşabilir; ama yalnız normal kullanıcıyı keser (yönetici / moderatör / korumalı ad kesilmez).
 *   Yetkisizin "ovr"ı yok sayılır.
 *
 * ÖZEL ODA (Digi CB eki — yönetici bir kanalda yalnız davetlilerin duyduğu bir oda açar):
 *   Oda kimliği = yöneticinin kurulum kimliği. Konular:
 *   • digicbserver/oz/<oda>       denetim (broker tüketir, İLETİLMEZ). Yönetici: {"t":"ac","ch":13},
 *                         {"t":"davet","id":"<kurulum>"}, {"t":"kapat"}. Davetli: {"t":"katil"}, {"t":"cik"}.
 *   • digicbserver/oz/<kurulum>   broker → istemci bildirimi (yalnız o istemciye): {"t":"davet"|"katildi"|"kapandi", oda, ch, ad}.
 *   • digicbserver/a/o<oda>/<id>  özel ses;  digicbserver/q/<oda>/<id> özel presence (digicbserver/p ile aynı biçim).
 *   Özel ses ve presence YALNIZ oda üyelerine (yönetici + katılan davetliler) iletilir, yalnız üyeler
 *   yayınlayabilir; normal kanaldaki hiç kimse (eski sürümler, diğer uygulamalar, joker abonelik) görmez.
 *   Kanal kilidi ayrı anahtardır (o<oda>): normal kanal ile özel oda birbirini meşgul etmez.
 *   YÖNETİM KANALI: kimliği sabit (YONETIM_ODASI), her zaman var olan özel oda. Yalnız yönetici ve moderatörler (o andaki
 *   web yetkisiyle) girer; yetkisize HİÇBİR yanıt gitmez, varlığı belli olmaz. Denetim digicbserver/oz/digicb-yonetim:
 *   {"t":"hazir"} (uygulama destekliyor), "katil", "cik", "cagir" (herkesi çağır, YONETIM_CAGRI_ARA_MS'de bir), "red".
 *   Bildirimler digicbserver/oz/<kurulum>: "yetki" {v,n}, "durum" {n}, "katildi", "kapandi", "cagri" {ad}, "cagrildi" {n},
 *   "bekle" {s}, "geldi" {ad}, "redetti" {ad}. Gizli yönetici ("hid") sayıda ve geldi / redetti'de moderatöre bildirilmez.
 *   Canlı çeviri metni bu odada da geçer: digicbserver/t/odigicb-yonetim/<id> (diğer özel odalarda geçmez).
 *   Yönetici odayı kapatınca ya da ODA_KAPANIS_MS boyunca bağlı olmayınca oda kapanır, üyelere "kapandi" gider.
 * ══════════════════════════════════════════════════════════════════════════
 */

const net = require('net');
const tls = require('tls');
const fs = require('fs');
const crypto = require('crypto');
const https = require('https');

/* ── Sabitler ─────────────────────────────────────────────────────────────── */

const ONEK = 'digicbserver/';
const KIMLIK_ONEK = 'digicbserver-';
const YENI_KULLANICI = 'digicbserver';
/*
 * GEÇİŞ (eski sürümler): cb.legacyUntil tarihine kadar eski uygulama sürümleri eski ortak parola
 * ve eski konu önekiyle bağlanabilir; broker iki öneki birbirine çevirir (herkes birbirini duyar).
 * Geçiş bitince bu iki sabit ve "eski" yolları silinecek.
 */
const ESKI_ONEK = 'chwi/';
const ESKI_KIMLIK_ONEK = 'chwi-';
const ESKI_DEVRALMA_MS = 30000;      // eski sürüm: keepalive yoksa başka adresten devralma için gereken sessizlik
const IMZALI_KURULUM_MAKS = 200000;
const UYGULAMALAR = ['dcb', 'dv'];
/*
 * ACİL ANONS İSTASYONU (dvpx-anons, AFAD deprem anonsu): isteğe bağlı üçüncü kimlik "anons".
 * Anahtarı cb.appKeys.anons; yalnız bu makineden (loopback) bağlanabilir. Konuşmak istediği kanalda
 * kilidi HER ZAMAN alır (konuşan mandaldan düşer); yönetici "üstüne konuş"u da onu kesemez.
 * Adı (cb.announcerNames, varsayılan ["AFAD"]) korunur: başka istemci bu adla görünemez.
 */
const ANONS_UYGULAMA = 'anons';
const ANONS_ADLARI_VARSAYILAN = ['AFAD'];
/*
 * DENETİM BOTU (digicb-bot, her mod için bir bağlantı): isteğe bağlı dördüncü kimlik "bot". Anahtarı cb.appKeys.bot;
 * yalnız bu makineden bağlanır, hiçbir kanalda konuşamaz. Anahtar tanımlıysa cb.botName (varsayılan "Digi CB") korunur.
 * MUAF: yönetici, moderatör, korunan adlar ve acil anons. Bunların sesi bota HİÇ iletilmez, bot bildirimi de uygulanmaz.
 * Bildirim: "digicbserver/bot" (broker tüketir, iletilmez), yük {"id","ch","md","t":tür,"u":düşür mü,"w":uyar mı,"x":not}.
 * Broker hedefin az önce o kanal + modda konuştuğunu ve muaf olmadığını denetler; `u` ise mandaldan düşürür, olayı
 * sonraki eşitlemede web'e `bot_events` ile bildirir (web uyarıyı kullanıcının dilinde gönderir ve günlüğe yazar).
 */
const BOT_UYGULAMA = 'bot';
const BOT_ADI_VARSAYILAN = 'Digi CB';
const BOT_TURLER = new Set(['stuck', 'stuck_bg', 'music', 'noise', 'speech']);
const BOT_KIMLIK_RE = /^digicbbot/;
const BOT_KONUSMA_MS = 60 * 1000;     // bildirim, hedefin son sesinden en çok bu kadar sonra kabul edilir
const ANAHTAR_MIN = 32;
const KES_GECIKME_MS = 400;
// Yönetici/moderatör "kes"inden sonra Digi CB dışı istemci (Digi Voice CB, eski sürüm) bu süre yeniden bağlanamaz:
// Digi CB uygulaması ctl.php'den kesme iletisini alıp kendisi durur; diğerleri hemen yeniden bağlanıyordu.
const KESIK_BEKLEME_MS = 10 * 60 * 1000;
const DUSUR_TEKRAR_MS = 5000; // aynı mandaldan düşürme komutunun ikinci kez uygulanmadığı süre   // kesmeden önce dürtmenin istemciye ulaşması için
const MAX_FRAME = 64 * 1024;
const MAX_MQTT_PAKET = 64 * 1024;
const MAX_MQTT_TAMPON = 128 * 1024;
const MAX_HEADER = 8 * 1024;
const SNIFF_MS = 5000;
const EL_SIKISMA_MS = 10000;
const CONNECT_MS = 10000;
const MAX_ABONELIK = 200;
const YAYIN_LIMITI = 120;            // istemci başına saniyede PUBLISH
const TIKANMA_ESIGI = 256 * 1024;
const TUTMA_TTL_MS = 15 * 60 * 1000;
const TUTMA_MAKS = 10000;
const SUPUR_MS = 1000;

const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const VARSAYILAN_KULLANICI = 'dvcb';
const VARSAYILAN_PAROLA = 'dvcb-27MHz';
const VARSAYILAN_MAKS_ISTEMCI = 500;

const SYNC_MIN_MS = 1000;
const SYNC_TIMEOUT_MS = 6000;
const SES_SUSMA_MS = 1500;           // mandaldan düşürme: bu kadar sessizlik yayını bitirir
const KANAL_SUSMA_MS = 600;          // kanal kilidi: konuşan bu kadar susarsa kanal boşalır
const BREAK_IZIN_MS = 2500;          // "Break, break" bildiriminden sonra bipin meşgul kanala geçebildiği süre
const SSTV_KANALLARI = new Set(['6', '7', '24', '25', '52', '53', '76', '77']);
const KILIT_LOG_MS = 5000;           // aynı istemci için "üstüne bastı" günlük satırı aralığı
const KANAL_KILIDI_MAKS = 2000;
const ODA_KAPANIS_MS = 30000;        // özel oda: yönetici bu kadar bağlı olmazsa oda kapanır
const ODA_MAKS = 200;
const YONETIM_ODASI = 'digicb-yonetim';        // Yönetim Kanalı: ayrılmış oda kimliği (hiçbir kurulum kullanamaz)
const YONETIM_CAGRI_ARA_MS = 60 * 1000;        // "Herkesi çağır" en çok bu sıklıkta
const YONETIM_CAGRI_GEC_MS = 2 * 60 * 1000;    // çağrıdan sonra bu süre içinde bağlanan da çağrıyı görür
const YONETIM_CAGRI_OMUR_MS = 10 * 60 * 1000;  // çağırana geldi / redetti bilgisi bu süre boyunca gider
const ODA_UYE_MAKS = 50;
const KIMLIK_RE = /^[A-Za-z0-9_-]{8,64}$/;
const IP_MAKS_VARSAYILAN = 100;       // cb.maxPerIp: bir adresten en çok bu kadar bağlantı (loopback hariç)
const IP_BEKLEYEN_MAKS = 20;          // bir adresten henüz MQTT CONNECT'i tamamlamamış en çok bağlantı
const ANAHTARSIZ_SURE_S = 120;        // keepalive=0 isteyen istemci için varsayılan sessizlik süresi (sn)
const TUTMA_YUK_MAKS = 8 * 1024;      // tutulan (retained) mesaj en çok bu kadar bayt olabilir
const TUTMA_KONU_RE = /^digicbserver\/[pqy]\//;   // yalnız presence (p, q) ve yol durumu (y) tutulur
const TIKANMA_KES = 4 * 1024 * 1024;  // yazma tamponu bu kadar biriken (okumayan) istemci düşürülür
const ADAY_SEVIYE_MAKS = 6;           // abone dizini: bundan derin konular tek tek eşleştirilir
const ADAY_ONBELLEK_MAKS = 4096;
const SES_YUK_MAKS = 4096;            // ses (a/) paketi en çok bu kadar bayt: gerçek paket birkaç yüz bayttır (60 ms Opus)
const METIN_YUK_MAKS = 4096;          // canlı çeviri metni (t/) en çok bu kadar bayt
const METIN_KARAKTER_MAKS = 600;      // metnin kendisi en çok bu kadar UTF-16 birimi (uygulamadaki sınır)
const METIN_SURE_MS = 30000;          // metin, konuşmanın bitişinden en çok bu kadar sonra kabul edilir
const TUT_GONDERIM_MAKS = 16 * 1024 * 1024;   // jokerli abonelikte istemci başına tutulan mesaj gönderimi (pencere başına)
const TUT_GONDERIM_PENCERE_MS = 10000;
// Sunucu tarafı yayın süresi sınırı (TOT): uygulamadaki en uzun süreli seçenek 600 sn'dir; sınır uygulamada
// denetlendiğinden değiştirilmiş bir istemci kanalı saatlerce tutabilir. Kesintisiz yayın bu süreyi aşarsa ses
// atılır (kanal kilidi boşalır) ve kısa bir bekleme uygulanır. Yönetici, acil anons, yerel bağlantı ve özel
// odalar muaftır. cb.maxTxSec ile değiştirilir (0 = kapalı).
// Konu sahipliği: bir bağlantı presence (p/), ses (a/) ve yol durumu (y/) konularına yalnız KENDİ kurulum
// kimliğiyle yayın yapabilir; yoksa uygulama anahtarını ele geçiren biri başkası adına konuşur, onun durumunu
// siler ya da sahte yol uyarısı bırakır. cb.ownTopics: "enforce" (varsayılan) | "log" (yalnız günlüğe yaz) | "off".
// cb.runtimeFile verilirse bu JSON dosyasındaki {"ownTopics": "..."} değeri yeniden başlatmadan geçerli olur.
const SAHIPLIK_MODLARI = ['enforce', 'log', 'off'];
const SAHIPLIK_LOG_MS = 60000;
const CALISMA_DOSYA_MS = 10000;
const TOT_VARSAYILAN_SN = 620;
const TOT_BEKLEME_MS = 10000;
const TLS_YENILE_MS = 10 * 60 * 1000;   // sertifika dosyası bu aralıkla yoklanır
// Tutulan mesaj deposu ortaktır (TUTMA_MAKS): tek istemci binlerce konuya saklı mesaj yazıp belleği şişirmesin,
// kapasite dolunca başkalarının presence'ını depodan attırmasın. Uygulama kişi başına en çok 5 konu tutar
// (presence, özel oda presence'ı, 3 yol durumu yuvası).
const TUT_ISTEMCI_MAKS = 32;          // bir bağlantının aynı anda tutabildiği farklı konu
const TUT_IP_CARPAN = 8;              // bir adresin tutabildiği konu = cb.maxPerIp × bu (ortak NAT arkasındakiler için)
const TESLIM_MAKS = 500;              // web'e bildirilmeyi bekleyen teslim onayı üst sınırı
const WEB_ONBELLEK_ARA_MS = 30000;    // web eşitleme önbelleği en sık bu aralıkla diske yazılır
const BOS_ALICI = new Map();
// Seyrek presence (yetenek "digicbserver/k/1"): bunu bildiren istemciye DEĞİŞMEYEN presence tazelemesi
// iletilmez; yalnız değişiklik, ayrılış ve en geç SEYREK_MS'de bir tam kopya gider. Bildirmeyen (eski)
// istemciler her tazelemeyi eskisi gibi alır (istasyonu 90 sn'de düşürdükleri için).
const SEYREK_FILTRE = 'digicbserver/k/1';
const SEYREK_MS = 10 * 60 * 1000;
// Kanal kısıtlaması (yetenek "digicbserver/k/2"): abone olana TX/RX'e kapalı kanal + mod listesi gönderilir.
const KISIT_FILTRE = 'digicbserver/k/2';
const KISIT_TX = 1;
const KISIT_RX = 2;
const KISIT_AFAD = 4;
const KANAL_MAKS = 999;             // en büyük kanal numarası
const KISIT_YOK = 16;               // kanal silinmiş / hiç eklenmemiş: yönetici de konuşamaz; yalnız içeride
const KISIT_KAPALI = 8;             // kanal kullanımda değil (web "chopen"); yalnız içeride, istemciye bayrak olarak gitmez
const KISIT_DURT_MS = 3000;          // TX'e kapalı kanalda konuşana 'u' dürtmesi en çok bu sıklıkta gider
const UYARI_PENCERE_MS = 5 * 60 * 1000;   // kanal uyarısı: "konuşan" sayılma ve boş kanal penceresi
const UYARI_BOSLUK_MS = 30 * 1000;        // bundan uzun sessizlik görüşmeyi bitirir (süre baştan sayılır)
const UYARI_OTO_ARA_MS = 10 * 60 * 1000;  // otomatik uyarı aynı kanal + moda en çok bu sıklıkta
const UYARI_EL_ARA_MS = 15 * 1000;        // elle uyarı aynı kanal + moda en çok bu sıklıkta
const UYARI_TURLER = new Set(['call', 'emergency', 'road']);
const SEYREK_TTL_S = 900;             // yetenekli istemcinin kullanacağı istasyon zaman aşımı (sn)
const SEYREK_KONUM = 0.003;           // ~300 m'den küçük konum oynaması değişiklik sayılmaz

const MQTT = { CONNECT: 1, CONNACK: 2, PUBLISH: 3, PUBACK: 4, SUBSCRIBE: 8, SUBACK: 9,
  UNSUBSCRIBE: 10, UNSUBACK: 11, PINGREQ: 12, PINGRESP: 13, DISCONNECT: 14 };

/* ── Günlük yardımcısı (debug yoksa sessiz) ───────────────────────────────── */

function guvenliLog(l) {
  const bos = () => {};
  const f = (ad) => (l && typeof l[ad] === 'function' ? l[ad].bind(l) : bos);
  return { info: f('info'), warn: f('warn'), error: f('error'), debug: f('debug') };
}

/* ── Yapılandırma ─────────────────────────────────────────────────────────── */

/**
 * cfg.cb'yi okur. Sertifika dosyaları BİR KEZ okunur; herhangi bir hata CB
 * TLS'ini devre dışı bırakır (düz CB ve DVPX etkilenmez).
 */
function okuAyar(cfg, log) {
  const c = (cfg && cfg.cb && typeof cfg.cb === 'object') ? cfg.cb : {};
  const listenTls = (cfg && cfg.listen && cfg.listen.tls) || {};

  const ayar = {
    enabled: c.enabled !== false,
    ownTopics: SAHIPLIK_MODLARI.includes(c.ownTopics) ? c.ownTopics : 'enforce',
    runtimeFile: typeof c.runtimeFile === 'string' && c.runtimeFile ? c.runtimeFile : null,
    totMs: Number.isFinite(Number(c.maxTxSec)) && Number(c.maxTxSec) >= 0 && c.maxTxSec !== null && c.maxTxSec !== ''
      ? Math.floor(Number(c.maxTxSec)) * 1000 : TOT_VARSAYILAN_SN * 1000,
    user: String(c.user || VARSAYILAN_KULLANICI),
    password: String(c.password || VARSAYILAN_PAROLA),
    maxClients: Number.isFinite(Number(c.maxClients)) && Number(c.maxClients) > 0
      ? Math.floor(Number(c.maxClients)) : VARSAYILAN_MAKS_ISTEMCI,
    maxPerIp: Number.isFinite(Number(c.maxPerIp)) && Number(c.maxPerIp) > 0
      ? Math.floor(Number(c.maxPerIp)) : IP_MAKS_VARSAYILAN,
    tlsCtx: null,
    tlsDosya: null,
    webSync: null,
    appKeys: {},
    // Eski sürüm geçişi YALNIZ açıkça istenirse açılır (cb.legacy: true ya da cb.legacyUntil).
    // Varsayılan kapalı: belgelenen kurulum ortak parolayla kimseyi kabul etmez.
    legacy: c.legacy === true || (c.legacy !== false && c.legacyUntil !== undefined && c.legacyUntil !== null),
    legacyUntil: null,
    anonsAdlari: new Set(),
    botAdi: null,
  };
  const ak = (c.appKeys && typeof c.appKeys === 'object') ? c.appKeys : {};
  for (const u of UYGULAMALAR) {
    if (typeof ak[u] === 'string' && ak[u].length >= ANAHTAR_MIN) { ayar.appKeys[u] = ak[u]; }
  }
  if (typeof ak[ANONS_UYGULAMA] === 'string' && ak[ANONS_UYGULAMA].length >= ANAHTAR_MIN) {
    ayar.appKeys[ANONS_UYGULAMA] = ak[ANONS_UYGULAMA];
  }
  if (typeof ak[BOT_UYGULAMA] === 'string' && ak[BOT_UYGULAMA].length >= ANAHTAR_MIN) {
    ayar.appKeys[BOT_UYGULAMA] = ak[BOT_UYGULAMA];
    ayar.botAdi = adIskeleti(typeof c.botName === 'string' && c.botName ? c.botName : BOT_ADI_VARSAYILAN) || null;
  }
  const adlar = Array.isArray(c.announcerNames) ? c.announcerNames : ANONS_ADLARI_VARSAYILAN;
  for (const a of adlar) { const sk = adIskeleti(a); if (sk) { ayar.anonsAdlari.add(sk); } }
  if (c.legacyUntil !== undefined && c.legacyUntil !== null) {
    const t = Date.parse(String(c.legacyUntil));
    if (Number.isFinite(t)) { ayar.legacyUntil = t; } else { log.warn(`CB: cb.legacyUntil okunamadi: ${c.legacyUntil}`); ayar.legacy = false; }
  }
  const w = c.webSync;
  if (w && typeof w === 'object' && /^https:\/\//.test(String(w.url || '')) && String(w.token || '').length >= 32) {
    ayar.webSync = {
      url: String(w.url),
      token: String(w.token),
      intervalMs: Math.max(SYNC_MIN_MS, Number(w.intervalMs) || 3000),
      // İsteğe bağlı: son başarılı eşitlemenin kalıcı kısmı bu dosyada tutulur; yeniden başlatmada web'e
      // ulaşılamazsa engeller / korumalı adlar / yöneticiler buradan yüklenir.
      cacheFile: typeof w.cacheFile === 'string' && w.cacheFile ? w.cacheFile : null,
    };
  }

  // TLS İSTEĞE BAĞLIDIR: varsayılan kapalı (ws:// düz). cb.tls=true ve sertifika
  // varsa açılır; sertifika yoksa sessizce kapalı kalır (uyarı basılmaz).
  const tlsIstendi = c.tls === true;
  const certYolu = c.tlsCert || listenTls.cert || null;
  const keyYolu = c.tlsKey || listenTls.key || null;
  if (!tlsIstendi) {
    ayar.tlsCtx = null;
  } else if (certYolu && keyYolu) {
    try {
      ayar.tlsCtx = tls.createSecureContext({
        cert: fs.readFileSync(certYolu),
        key: fs.readFileSync(keyYolu),
      });
      ayar.tlsDosya = { cert: certYolu, key: keyYolu, damga: tlsDamga(certYolu, keyYolu) };
    } catch (err) {
      log.warn(`CB TLS devre disi / CB TLS disabled: ${err.message}`);
      ayar.tlsCtx = null;
      // Dosyalar sonradan gelirse (sertifika henüz alınmadı) yeniden başlatmadan açılır.
      ayar.tlsDosya = { cert: certYolu, key: keyYolu, damga: tlsDamga(certYolu, keyYolu) };
    }
  } else if (certYolu || keyYolu) {
    log.warn('CB TLS devre disi: tlsCert ve tlsKey birlikte verilmeli / both tlsCert and tlsKey are required');
  }
  return ayar;
}

function tlsDamga(certYolu, keyYolu) {
  try { return `${fs.statSync(certYolu).mtimeMs}/${fs.statSync(keyYolu).mtimeMs}`; } catch (err) { return null; }
}

/**
 * Sertifika dosyası değiştiyse (Let's Encrypt yenilemesi) yeniden yükler: servis yeniden başlatılmaz, bağlı
 * istemciler düşmez, yeni bağlantılar yeni sertifikayı alır. Yeni dosya bozuksa eskisi kullanılmaya devam eder.
 * Açılışta dosya yoktuysa (sertifika sonradan alındı) TLS yolu da böyle açılır.
 */
function tlsYenile(ayar, log) {
  const d = ayar.tlsDosya;
  if (!d) { return false; }
  const damga = tlsDamga(d.cert, d.key);
  if (damga === null || damga === d.damga) { return false; }
  d.damga = damga;
  try {
    ayar.tlsCtx = tls.createSecureContext({ cert: fs.readFileSync(d.cert), key: fs.readFileSync(d.key) });
    log.info('CB: TLS sertifikasi yeniden yuklendi / TLS certificate reloaded');
    return true;
  } catch (err) {
    log.warn(`CB: yeni TLS sertifikasi yuklenemedi, eskisi kullaniliyor: ${err.message}`);
    return false;
  }
}

/** TCP sunucusu nesnesini (ilk seviye özelliklerde) bulur. */
function netSunucuBul(tcp) {
  if (!tcp || typeof tcp !== 'object') { return null; }
  for (const anahtar of Object.keys(tcp)) {
    const v = tcp[anahtar];
    if (v instanceof net.Server) { return v; }
  }
  return null;
}

/* ── Ham yardımcılar ──────────────────────────────────────────────────────── */

/** Sunucudan istemciye WebSocket çerçevesi (maskesiz). */
function wsKare(op, yuk) {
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
    bas.writeUInt32BE(0, 2);
    bas.writeUInt32BE(n, 6);
  }
  bas[0] = 0x80 | op;
  return Buffer.concat([bas, yuk]);
}

/** MQTT kalan uzunluk (remaining length) kodlaması. */
function kalanUzunluk(n) {
  const cikti = [];
  let x = n;
  do {
    let d = x % 128;
    x = Math.floor(x / 128);
    if (x > 0) { d |= 0x80; }
    cikti.push(d);
  } while (x > 0);
  return Buffer.from(cikti);
}

/** MQTT UTF-8 dizgi: 2 bayt uzunluk + içerik. */
function mqttDizgi(s) {
  const b = Buffer.from(s, 'utf8');
  const h = Buffer.alloc(2);
  h.writeUInt16BE(b.length, 0);
  return Buffer.concat([h, b]);
}

/** MQTT paketi: sabit başlık (tip+bayrak) + kalan uzunluk + gövde. */
function mqttPaket(baslik, govde) {
  return Buffer.concat([Buffer.from([baslik]), kalanUzunluk(govde.length), govde]);
}

/** MQTT konu eşleşmesi (+ ve # joker kuralları). */
function eslesir(filtre, konu) {
  const f = filtre.split('/');
  const t = konu.split('/');
  for (let i = 0; i < f.length; i += 1) {
    if (f[i] === '#') { return true; }
    if (i >= t.length) { return false; }
    if (f[i] !== '+' && f[i] !== t[i]) { return false; }
  }
  return f.length === t.length;
}

/**
 * Bir konuyla eşleşebilecek TÜM filtreler (eslesir ile aynı kural): her seviye ya kendisi ya '+',
 * ayrıca her önekten sonra '#'. Abone dizininde yalnız bunlara bakılır; böylece bir yayın bağlı
 * istemci sayısından bağımsız olarak yalnız abonelerine dağıtılır. Çok derin konuda null (yavaş yol).
 */
function konuAdaylari(konu) {
  const t = konu.split('/');
  const L = t.length;
  if (L > ADAY_SEVIYE_MAKS) { return null; }
  const out = [];
  for (let j = 0; j <= L; j += 1) {
    const adet = 1 << j;
    for (let m = 0; m < adet; m += 1) {
      let on = '';
      for (let i = 0; i < j; i += 1) { on += (i ? '/' : '') + (((m >> i) & 1) ? '+' : t[i]); }
      out.push(j ? `${on}/#` : '#');
      if (j === L) { out.push(on); }
    }
  }
  return out;
}

/** Presence'ın karşılaştırma imzası: konum dışındaki alanlar + konum (küçük oynama değişiklik sayılmaz). */
function presenceImzasi(j) {
  const lat = typeof j.lat === 'number' ? j.lat : null;
  const lon = typeof j.lon === 'number' ? j.lon : null;
  const k = { ...j };
  delete k.lat;
  delete k.lon;
  return { govde: JSON.stringify(k), lat, lon };
}

function presenceAyni(a, b) {
  if (!a || !b || a.govde !== b.govde) { return false; }
  if ((a.lat === null) !== (b.lat === null) || (a.lon === null) !== (b.lon === null)) { return false; }
  if (a.lat !== null && Math.abs(a.lat - b.lat) > SEYREK_KONUM) { return false; }
  if (a.lon !== null && Math.abs(a.lon - b.lon) > SEYREK_KONUM) { return false; }
  return true;
}

/** Abonelik filtresi geçerli mi? (# yalnızca sonda, + tam seviye) */
function filtreGecerli(f) {
  if (!f || f.length > 256) { return false; }
  const parca = f.split('/');
  for (let i = 0; i < parca.length; i += 1) {
    const p = parca[i];
    if (p === '#') { if (i !== parca.length - 1) { return false; } }
    else if (p.includes('#') || (p.includes('+') && p !== '+')) { return false; }
  }
  return true;
}

/** Yayın konusu geçerli mi? (joker içermez, boş değil) */
function konuGecerli(k) {
  return !!k && !k.includes('+') && !k.includes('#');
}

/** Konunun seviye sayısı ('/' ile ayrılan parça sayısı). */
function seviyeSayisi(k) {
  let n = 1;
  for (let i = 0; i < k.length; i += 1) { if (k.charCodeAt(i) === 47) { n += 1; } }
  return n;
}

/** Sabit zamanlı parola karşılaştırması (SHA-256 özeti üzerinden). */
function sabitEsit(a, b) {
  const ha = crypto.createHash('sha256').update(String(a)).digest();
  const hb = crypto.createHash('sha256').update(String(b)).digest();
  return crypto.timingSafeEqual(ha, hb);
}

/** Benzer görünen adları tek biçime indirger (web'deki nickSkeleton ile aynı). */
function adIskeleti(ad) {
  // Türkçe harf benzeri de sayılır (ÜLAK → ULAK): korumalı / engelli ad Türkçe harfle taklit edilemez.
  const tr = { 'Ç': 'C', 'Ğ': 'G', 'İ': 'I', 'Ö': 'O', 'Ş': 'S', 'Ü': 'U', 'ç': 'C', 'ğ': 'G', 'ı': 'I', 'i': 'I', 'ö': 'O', 'ş': 'S', 'ü': 'U' };
  const s = String(ad || '').replace(/[ÇĞİÖŞÜçğıiöşü]/g, (h) => tr[h]).toUpperCase()
    .replace(/[^A-Z0-9 _\-.]/g, '').replace(/[^A-Z0-9]/g, '');
  return s.replace(/[01I582]/g, (h) => ({ 0: 'O', 1: 'L', I: 'L', 5: 'S', 8: 'B', 2: 'Z' }[h]));
}

/** "digicbserver-<kurulum>" istemci kimliğinden kurulum kimliği (yoksa null). */
function kurulumKimligi(cid) {
  const s = String(cid || '');
  for (const on of [KIMLIK_ONEK, ESKI_KIMLIK_ONEK]) {
    if (s.startsWith(on) && KIMLIK_RE.test(s.slice(on.length))) { return s.slice(on.length); }
  }
  return null;
}

/** Uygulama kimlik parolası: HMAC-SHA256(uygulama anahtarı, istemci kimliği), küçük hex. */
function uygulamaImzasi(anahtar, cid) {
  return crypto.createHmac('sha256', anahtar).update(String(cid), 'utf8').digest('hex');
}


/** Susturulanın presence'ı: tx/sst/ovr false, brk silinir (diğerleri onu yayında görmesin). Değişiklik yoksa aynı Buffer. */
function presenceGizle(yuk) {
  try {
    const j = JSON.parse(yuk.toString('utf8'));
    if (!j || typeof j !== 'object' || Array.isArray(j)) { return yuk; }
    let d = false;
    for (const k of ['tx', 'sst', 'ovr']) { if (j[k] === true) { j[k] = false; d = true; } }
    if ('brk' in j) { delete j.brk; d = true; }
    return d ? Buffer.from(JSON.stringify(j), 'utf8') : yuk;
  } catch (err) { return yuk; }
}

/** Konunun sahibi: digicbserver/p/<id>, digicbserver/q/<oda>/<id> ya da digicbserver/a/<kanal>/<id> → { tur: 'p'|'q'|'a', id } */
function konuSahibi(k) {
  const p = k.split('/');
  if (p.length === 3 && p[1] === 'p') { return { tur: 'p', id: p[2] }; }
  if (p.length === 4 && p[1] === 'q') { return { tur: 'q', id: p[3] }; }
  if (p.length === 4 && p[1] === 'a') { return { tur: 'a', id: p[3] }; }
  return null;
}

/** Özel oda konusu mu? digicbserver/a/o<oda>/<id> ya da digicbserver/q/<oda>/<id> → oda kimliği, değilse null. */
function ozelOda(k) {
  const p = k.split('/');
  if (p.length !== 4 || p[0] !== 'digicbserver') { return null; }
  if (p[1] === 'q') { return p[2]; }
  if ((p[1] === 'a' || p[1] === 't') && p[2].length > 1 && p[2][0] === 'o') { return p[2].slice(1); }
  return null;
}

function ipYaz(a) {
  return String(a || '').replace(/^::ffff:/, '');
}

/** MQTT gövdesinden UTF-8 dizgi okur. Sınır dışıysa hata fırlatır. */
function dizgiOku(govde, p) {
  if (p + 2 > govde.length) { throw new Error('MQTT dizgi uzunlugu eksik'); }
  const n = govde.readUInt16BE(p);
  if (p + 2 + n > govde.length) { throw new Error('MQTT dizgi tasiyor'); }
  return { s: govde.toString('utf8', p + 2, p + 2 + n), p: p + 2 + n };
}

/* ══ Aracı / Broker ══════════════════════════════════════════════════════════ */

class CbAraci {
  constructor(ayar, log) {
    this.ayar = ayar;
    this.log = log;
    /** @type {Set<object>} CB el sıkışmasını geçmiş ya da bekleyen tüm istemciler */
    this.istemciler = new Set();
    /** clientId -> istemci (aynı kimlikle yeni bağlantı eskisini düşürür) */
    this.kimlikler = new Map();
    /** İmzalı uygulamayla bağlanmış kurulum kimlikleri: eski sürüm (ortak parola) bunları kullanamaz. */
    this.imzaliKurulumlar = new Set();
    /** konu -> { yuk: Buffer, qos, ts } */
    this.tutulan = new Map();
    this.tutIp = new Map();        // adres -> o adresin tuttuğu konu sayısı
    this.tutYazan = null;          // o an yayını işlenen istemci (tutulan mesaj kotası için)
    /** Abone dizini: filtre -> Map(istemci -> verilen QoS). yay() yalnız eşleşebilecek filtrelere bakar. */
    this.aboneDizin = new Map();
    /** konu -> eşleşebilecek filtreler (konuAdaylari önbelleği) */
    this.adayOnbellek = new Map();
    /** adres -> { toplam, bekleyen }: adres başına bağlantı sınırı */
    this.ipSayac = new Map();
    this.ipLog = 0;
    this.sonrakiId = 1;
    this.supurTimer = null;
    this.sayac = { yayin: 0, hizDusen: 0, tikanmaDusen: 0, kilitDusen: 0, susturDusen: 0, seyrekAtlanan: 0, kisitDusen: 0 };
    /** kanal -> { c: kanalı tutan (konuşan) istemci, son: son ses çerçevesinin zamanı } */
    this.kanalKilidi = new Map();
    /** Özel odalar: oda (yöneticinin kurulum kimliği) -> { kanal, ad, davetli: Set, uyeler: Set, kapanis: zamanlayıcı } */
    this.odalar = new Map();
    /** Yönetim Kanalı üyeleri (kurulum kimliği) ve son çağrı { iid, ad, sk, yon, zaman, cagrilan: Set, bildirilen: Set } */
    this.yonetimUyeler = new Set();
    this.yonetimCagri = null;
    /** Web eşitlemesinden gelen son durum / last state from the web sync */
    this.web = {
      tamam: false,                       // en az bir kez başarıyla eşitlendi mi
      engel: { install: new Set(), nick: new Set(), ip: new Set() },
      korunan: new Set(),                 // korumalı ad iskeletleri
      yoneticiler: new Map(),             // sha256(anahtar) -> { nick, id }
      modKorunan: new Set(),              // moderatör CB adı iskeletleri
      modlar: new Map(),                  // sha256(anahtar) -> { nick, id, p: Set('kick'|'unlatch'|'message'|'block'|'talkover') }
      suruyor: false,
      hata: 0,
      adTeslim: [],                       // teslim edilen ad değişiklikleri (sonraki eşitlemede web'e bildirilir)
      adGonderim: new Map(),              // kurulum -> { nick, zaman }: aynı değişiklik ikinci kez gönderilmez
      kesilen: new Map(),                 // kurulum -> bitiş zamanı (ms): yönetici kesti, KESIK_BEKLEME_MS bağlanamaz
      sessiz: new Map(),                  // kurulum -> bitiş zamanı (ms, 0 = süresiz): SUSTURULAN (sesi sessizce atılır)
      kisit: new Map(),                   // kanal * 8 + mod -> bayrak (KISIT_TX | KISIT_RX | KISIT_AFAD): KANAL KISITLAMASI
      roller: undefined,                  // rozet listesi {a:[yönetici], m:{moderatör: kanal|''}}: k/2 yükünde "r" (eski uygulamalar yok sayar)
      acikKanal: null,                    // web "chopen": mod başına kanal haritası '0'/'1'/'2' (null = web bildirmiyor)
      kisitYuk: '{"l":[]}',               // "digicbserver/k/2" abonelerine giden liste
      // KANAL UYARISI: oto = otomatik açık, esik = görüşme süresi eşiği (ms), ozel = kanal * 8 + mod -> tür,
      // ozelKanal = herhangi bir modda özel olan kanallar, kacin = önerilmeyecek kanallar (geçit)
      uyari: { oto: false, esik: 5 * 60 * 1000, ozel: new Map(), ozelKanal: new Set(), kacin: new Set() },
      kanalEngel: new Map(),              // kurulum -> Map(kanal * 8 + mod -> { sus, eng }: bitiş ms | 0 süresiz | undefined yok)
      ustuneTeslim: [],                   // moderatörün üstüne konuşup kestiği yayınlar (işlem kaydı)
      botOlay: [],                        // denetim botunun olayları (sonraki eşitlemede web'e)
      uyariTeslim: [],                    // gönderilen uyarılar (sonraki eşitlemede web'e bildirilir)
    };
    /** kanal * 8 + mod -> { bas: görüşmenin başı, son: son ses, kisiler: Map(kurulum -> son ses), otoSon, elSon } */
    this.konusma = new Map();
    this.konusmaSupur = 0;
    /** yay() sırasında: ses yalnız yöneticilere iletilir (RX'e kapalı kanal + mod) */
    this.yalnizYonetici = false;
    /** yay() sırasında: sesin kanal * 8 + mod'u (o kanaldan engellenen alıcılara iletilmez); yoksa -1 */
    this.sesKonum = -1;
  }

  basla() {
    this.calismaDosyasiOku();
    if (this.ayar.runtimeFile) {
      this.calismaTimer = setInterval(() => this.calismaDosyasiOku(), CALISMA_DOSYA_MS);
      if (this.calismaTimer.unref) { this.calismaTimer.unref(); }
    }
    this.supurTimer = setInterval(() => this.supur(), SUPUR_MS);
    if (this.supurTimer.unref) { this.supurTimer.unref(); }
    if (this.ayar.webSync) {
      this.webOnbellekOku();
      this.esitTimer = setInterval(() => this.esitle(), this.ayar.webSync.intervalMs);
      if (this.esitTimer.unref) { this.esitTimer.unref(); }
      setTimeout(() => this.esitle(), 500).unref();
      this.log.info(`CB: web esitlemesi acik (${this.ayar.webSync.intervalMs} ms)`);
    }
  }

  /* ── Yönetim: web eşitlemesi ───────────────────────────────────────── */

  /** İstemcinin geçerli yönetici kaydı ({nick,id}) ya da null. */
  yonetici(c) {
    if (!c.yoneticiHash) { return null; }
    const y = this.web.yoneticiler.get(c.yoneticiHash);
    return y && y.id === c.iid ? y : null;
  }

  /** İstemcinin geçerli moderatör kaydı ({nick,id,p}) ya da null. Yönetici anahtarı öncelikli. */
  moderator(c) {
    if (!c.yoneticiHash || this.yonetici(c)) { return null; }
    const m = this.web.modlar.get(c.yoneticiHash);
    return m && m.id === c.iid ? m : null;
  }

  /** Denetim botundan muaf mı: yönetici, moderatör, korunan ad, acil anons ve botun kendisi. */
  botMuaf(c) {
    return c.app === ANONS_UYGULAMA || c.app === BOT_UYGULAMA || !!this.yonetici(c) || !!this.moderator(c) || this.korunanAd(c.ad);
  }

  /** Bot bildirimi (digicbserver/bot): denetlenir, uygulanır, web kuyruğuna eklenir. */
  botBildirim(bot, yuk) {
    let j = null;
    try { j = JSON.parse(yuk.toString('utf8')); } catch (err) { return false; }
    if (!j || typeof j !== 'object' || !KIMLIK_RE.test(String(j.id || '')) || !BOT_TURLER.has(j.t)) { return false; }
    const simdi = Date.now();
    let h = null;
    for (const c of this.istemciler) { if (c.iid === j.id && c.baglandi && !c.kapali) { h = c; break; } }
    if (!h || this.botMuaf(h)) { return false; }
    const y = h.metinYayin;   // sesi son iletilen kanal + mod
    if (!y || y.kanal !== j.ch || y.mod !== j.md || simdi - y.son > BOT_KONUSMA_MS) { return false; }
    const surer = simdi - h.sonSes < SES_SUSMA_MS;
    const dusur = j.u === true && surer;   // yayını bittiyse düşürülecek bir şey yok
    if (dusur) { this.dusur(h, 'bot'); }
    this.web.botOlay.push({ id: h.iid, nick: h.ad || '', ch: j.ch, md: j.md, t: j.t, u: dusur ? 1 : 0, w: j.w === true ? 1 : 0,
      x: typeof j.x === 'string' ? j.x.slice(0, 200) : '', ts: Math.floor(simdi / 1000) });
    if (this.web.botOlay.length > TESLIM_MAKS) { this.web.botOlay.shift(); }
    setImmediate(() => this.esitle());   // uyarı bir sonraki tura kalmasın
    this.log.info(`CB: bot ${j.t} ${h.kimlik} (kanal ${j.ch}, mod ${j.md}${dusur ? ', dusuruldu' : ''}${j.w === true ? ', uyari' : ''})`);
    return true;
  }

  /**
   * "Üstüne konuş": c, konuşan k'nin yayınını kesebilir mi? Yönetici: yönetici / korumalı ad / anons dışında herkesi.
   * `talkover` izinli moderatör: yalnız normal kullanıcıyı (yönetici, moderatör ve korunan adlar kesilmez).
   */
  ustuneYetkili(c, k, kanal = null, md = null) {
    if (k.app === ANONS_UYGULAMA || this.yonetici(k)) { return false; }
    if (this.yonetici(c)) { return !(k.ad && this.web.korunan.has(adIskeleti(k.ad))); }
    const m = this.moderator(c);
    return !!m && m.p.has('talkover') && this.kapsamda(m, kanal, md) && !this.moderator(k) && !this.korunanAd(k.ad);
  }

  /** Moderatör bu kanal + modda yetkili mi? Alanı olmayan (tüm uygulama) moderatör her yerde. */
  kapsamda(m, kanal, md) {
    return !m.s || m.s.has(Number(kanal) * 8 + Number(md));
  }

  /**
   * Kanal engeli: istemci bu kanal + modda 'sus' (susturulmuş) ya da 'eng' (engelli) mi? Yoksa null.
   * Yönetici / moderatör / anons hiçbir zaman.
   */
  kanalEngeli(c, konum) {
    if (!c.iid || this.web.kanalEngel.size === 0) { return null; }
    const m = this.web.kanalEngel.get(c.iid);
    const e = m && m.get(konum);
    if (!e) { return null; }
    const simdi = Date.now();
    const etkin = (t) => t !== undefined && (t === 0 || simdi < t);
    const tur = etkin(e.eng) ? 'eng' : (etkin(e.sus) ? 'sus' : null);
    if (tur === null || c.app === ANONS_UYGULAMA || this.yonetici(c) || this.moderator(c)) { return null; }
    return tur;
  }

  /** Presence'taki TX diğerlerinden gizlenir mi: genel susturma ya da bulunduğu kanal + modda susturma / engel. */
  txGizli(c) {
    return this.susturuldu(c) || (c.kanal !== null && c.kanal !== undefined && Number.isInteger(c.mod)
      && this.kanalEngeli(c, Number(c.kanal) * 8 + c.mod) !== null);
  }

  /** İstemciye giden kısıt listesi: genel liste + (varsa) kişinin engellendiği kanallar. */
  kisitListesi(c) {
    const m = c.iid ? this.web.kanalEngel.get(c.iid) : null;
    if (!m) { return this.web.kisitYuk; }
    const l = new Map(this.web.kisit);
    let ek = false;
    for (const k of m.keys()) {
      if (this.kanalEngeli(c, k) !== 'eng') { continue; }
      l.set(k, KISIT_TX | KISIT_RX);
      ek = true;
    }
    return ek ? this.kisitMetni(l) : this.web.kisitYuk;
  }

  /**
   * "digicbserver/k/2" yükü: kısıtlar + (web gönderiyorsa) rozet listesi "r" ve kanallar "k". 80'den sonraki ve FM dışı
   * 41-80'in kapalı kanalları "l"ye yazılmaz: eski sürümler oraya zaten giremez, liste şişmesin.
   */
  kisitMetni(m) {
    return JSON.stringify({ l: Array.from(m).filter(([k, f]) => !((f & KISIT_KAPALI) !== 0 && (k >> 3) > ((k & 7) === 0 ? 80 : 40)))
      .sort((a, b) => a[0] - b[0]).map(([k, f]) => [k >> 3, k & 7, f & 7]), r: this.web.roller, k: this.web.acikKanal || undefined });
  }

  /** Kanal + modun kısıt bayrakları (yoksa undefined). Web kanal listesi yolluyorsa listenin dışındaki kanal yoktur. */
  kisitBak(ch, md) {
    const ks = this.web.kisit.get(ch * 8 + md);
    if (ks !== undefined || !this.web.acikKanal || md > 4) { return ks; }
    return ch >= 1 && ch <= this.web.acikKanal[md].length ? undefined : KISIT_TX | KISIT_RX | KISIT_KAPALI | KISIT_YOK;
  }

  /** Kişiye özel kısıt listesi değişen abonelere yeniden gönderilir (engel başladı / kalktı / süresi doldu). */
  kisitTazele() {
    for (const alici of this.alicilar(KISIT_FILTRE).keys()) {
      if (alici.kisitSon !== undefined && alici.kisitSon !== this.kisitListesi(alici)) { this.kisitGonder(alici); }
    }
  }

  /** İstemci şu an susturulmuş mu? Yönetici / moderatör / anons hiçbir zaman. */
  susturuldu(c) {
    if (!c.iid || this.web.sessiz.size === 0) { return false; }
    const t = this.web.sessiz.get(c.iid);
    if (t === undefined || (t !== 0 && Date.now() >= t)) { return false; }
    return c.app !== ANONS_UYGULAMA && !this.yonetici(c) && !this.moderator(c);
  }

  /** Kanal kısıtlaması listesini "digicbserver/k/2" abonesine gönderir. */
  kisitGonder(c) {
    if (!c.baglandi || c.kapali) { return; }
    const liste = this.kisitListesi(c);
    c.kisitSon = liste;
    this.gonderSoket(c, wsKare(0x2, mqttPaket(0x30, Buffer.concat([mqttDizgi(this.disaCevir(c, KISIT_FILTRE)),
      Buffer.from(liste, 'utf8')]))));
  }

  /* ── Kanal uyarısı ─────────────────────────────────────────────────── */

  /** Web eşitlemesindeki "chnotice": ayarlar + elle istenen uyarılar. */
  uyariUygula(n) {
    const gecerli = (ch, md) => Number.isInteger(ch) && ch >= 1 && ch <= KANAL_MAKS && Number.isInteger(md) && md >= 0 && md <= 4;
    const ozel = new Map();
    const ozelKanal = new Set();
    for (const r of Array.isArray(n.special) ? n.special : []) {
      if (!Array.isArray(r)) { continue; }
      const ch = Number(r[0]);
      const md = Number(r[1]);
      if (gecerli(ch, md) && UYARI_TURLER.has(r[2])) { ozel.set(ch * 8 + md, r[2]); ozelKanal.add(ch); }
    }
    const kacin = new Set();
    for (const k of Array.isArray(n.avoid) ? n.avoid : []) {
      if (Number.isInteger(Number(k)) && Number(k) >= 1 && Number(k) <= KANAL_MAKS) { kacin.add(Number(k)); }
    }
    const dk = Number(n.min);
    this.web.uyari = { oto: n.auto === true || n.auto === 1, ozel, ozelKanal, kacin,
      esik: (Number.isFinite(dk) ? Math.min(60, Math.max(1, dk)) : 5) * 60 * 1000 };
    const simdi = Date.now();
    for (const s of Array.isArray(n.send) ? n.send.slice(0, 20) : []) {
      if (!s || typeof s !== 'object') { continue; }
      const ch = Number(s.ch);
      const md = Number(s.md);
      const tur = gecerli(ch, md) ? ozel.get(ch * 8 + md) : undefined;
      if (!tur) { continue; }
      const e = this.konusmaKaydi(ch * 8 + md, simdi);
      if (simdi - e.elSon < UYARI_EL_ARA_MS) { continue; }
      e.elSon = simdi;
      this.kanalUyarisi(ch, md, tur, s.all === true, false, typeof s.by === 'string' ? s.by.slice(0, 60) : '');
    }
  }

  konusmaKaydi(anahtar, simdi) {
    let e = this.konusma.get(anahtar);
    if (!e) {
      e = { bas: simdi, son: 0, kisiler: new Map(), otoSon: 0, elSon: 0 };
      this.konusma.set(anahtar, e);
    }
    return e;
  }

  /** İletilen her ses paketinde: kanal + modun görüşme süresi ve konuşanları güncellenir. */
  konusmaKaydet(c, kanal, mod, simdi) {
    if (!c.iid || c.app === ANONS_UYGULAMA || mod > 4) { return; }
    const ch = Number(kanal);
    if (!Number.isInteger(ch) || ch < 1 || ch > KANAL_MAKS) { return; }
    const e = this.konusmaKaydi(ch * 8 + mod, simdi);
    if (simdi - e.son > UYARI_BOSLUK_MS) { e.bas = simdi; }
    e.son = simdi;
    e.kisiler.set(c.iid, simdi);
  }

  /**
   * Önerilecek boş kanal: aynı modda en yakın; özel, DIGI, geçit, kısıtlı ve son 5 dk'da
   * konuşulan kanallar olmaz. Önce kimsenin durmadığı kanal aranır; yoksa yalnız konuşulmayan. Bulunamazsa 0.
   */
  bosKanal(ch, md, simdi) {
    const u = this.web.uyari;
    const maks = this.web.acikKanal ? this.web.acikKanal[md].length : (md === 0 ? 80 : 40);      // kapalı ve silinmişler kisit'te de vardır
    const konusulan = new Set();
    for (const [a, e] of this.konusma) { if (simdi - e.son <= UYARI_PENCERE_MS) { konusulan.add(a >> 3); } }
    const duran = new Set();
    for (const c of this.istemciler) { if (c.baglandi && !c.kapali && Number.isInteger(c.kanal)) { duran.add(c.kanal); } }
    const uygun = (k, bos) => k >= 1 && k <= maks && !konusulan.has(k) && !(bos && duran.has(k)) && !u.ozelKanal.has(k)
      && !u.kacin.has(k) && !SSTV_KANALLARI.has(String(k)) && !this.web.kisit.has(k * 8 + md);
    for (const bos of [true, false]) {
      for (let d = 1; d < Math.max(maks, ch); d += 1) {
        if (uygun(ch + d, bos)) { return ch + d; }
        if (uygun(ch - d, bos)) { return ch - d; }
      }
    }
    return 0;
  }

  /** Uyarıyı istemcinin kendi "digicbserver/n/<kurulum>" konusuna gönderir (abone değilse gitmez: eski sürüm, Digi Voice). */
  uyariGonder(c, yuk) {
    const konu = `${ONEK}n/${c.iid}`;
    let abone = false;
    for (const f of c.abonelikler.keys()) { if (eslesir(f, konu)) { abone = true; break; } }
    if (!abone) { return false; }
    this.gonderSoket(c, wsKare(0x2, mqttPaket(0x30, Buffer.concat([mqttDizgi(this.disaCevir(c, konu)), yuk]))));
    return true;
  }

  /**
   * Kanal uyarısı: o kanalda duran ve son 5 dk'da o kanal + modda konuşmuş istemcilere (herkes: o kanal + modda duran
   * herkese). Yönetici ve anons kimliği hariç. Döner: gönderilen istemci sayısı.
   */
  kanalUyarisi(ch, md, tur, herkes, oto, yapan) {
    const simdi = Date.now();
    const e = this.konusma.get(ch * 8 + md);
    const to = this.bosKanal(ch, md, simdi);
    const yuk = Buffer.from(JSON.stringify(to ? { t: tur, ch, md, to } : { t: tur, ch, md }), 'utf8');
    let n = 0;
    for (const c of this.istemciler) {
      if (!c.iid || !c.baglandi || c.kapali || c.app === ANONS_UYGULAMA || c.app === BOT_UYGULAMA || c.kanal !== ch || this.yonetici(c)) { continue; }
      if (herkes) {
        if (c.mod !== md) { continue; }
      } else {
        const t = e ? e.kisiler.get(c.iid) : undefined;
        if (t === undefined || simdi - t > UYARI_PENCERE_MS) { continue; }
      }
      if (this.uyariGonder(c, yuk)) { n += 1; }
    }
    if (this.web.uyariTeslim.length < 200) {
      this.web.uyariTeslim.push({ ch, md, t: tur, n, to, auto: oto ? 1 : 0, all: herkes ? 1 : 0, by: yapan || '' });
    }
    this.log.info(`CB: kanal uyarisi ${oto ? '(otomatik) ' : ''}kanal ${ch} mod ${md} ${tur}: ${n} istemci, onerilen ${to || '-'}`);
    return n;
  }

  /** 1 sn'de bir: otomatik uyarı denetimi + eski konuşma kayıtlarının atılması. */
  uyariSupur(simdi) {
    const u = this.web.uyari;
    if (u.oto) {
      for (const [anahtar, tur] of u.ozel) {
        const e = this.konusma.get(anahtar);
        if (!e || simdi - e.son > UYARI_BOSLUK_MS || e.son - e.bas < u.esik || simdi - e.otoSon < UYARI_OTO_ARA_MS) { continue; }
        e.otoSon = simdi;
        this.kanalUyarisi(anahtar >> 3, anahtar & 7, tur, false, true, '');
      }
    }
    if (simdi - this.konusmaSupur < 30000) { return; }
    this.konusmaSupur = simdi;
    for (const [anahtar, e] of this.konusma) {
      for (const [id, t] of e.kisiler) { if (simdi - t > UYARI_PENCERE_MS) { e.kisiler.delete(id); } }
      if (e.kisiler.size === 0 && simdi - e.son > UYARI_PENCERE_MS && simdi - e.otoSon > UYARI_OTO_ARA_MS
          && simdi - e.elSon > UYARI_EL_ARA_MS) { this.konusma.delete(anahtar); }
    }
  }

  /** Susturma durumu değişen istemcinin son presence'ı diğerlerine yeniden yayınlanır (TX göstergesi gizlenir / geri gelir). */
  presenceYenile(c) {
    const p = c.sonPresence;
    if (!p || c.kapali) { return; }
    this.yay(p.konu, this.txGizli(c) ? presenceGizle(p.yuk) : p.yuk, p.qos, p.tut, c);
  }

  /** Ad şu an korunan bir ad mı (yönetici ya da moderatör)? Moderatör dürtmesinde hedef olamaz. */
  korunanAd(ad) {
    if (!ad) { return false; }
    const sk = adIskeleti(ad);
    return !!sk && (this.web.korunan.has(sk) || this.web.modKorunan.has(sk));
  }

  /** Geçiş: eski sürüm bağlanabilir mi (cb.legacy ve cb.legacyUntil)? */
  eskiIzinli() {
    const a = this.ayar;
    return a.legacy && (a.legacyUntil === null || Date.now() < a.legacyUntil);
  }

  /** İstemcinin konusu → iç konu (eski sürüm eski öneki kullanır). Kapsam dışıysa null. */
  iceCevir(c, k) {
    if (c.eski) { return k.startsWith(ESKI_ONEK) ? ONEK + k.slice(ESKI_ONEK.length) : null; }
    return k.startsWith(ONEK) ? k : null;
  }

  /** Abonelik filtresi → iç filtre (ilk seviye + / # ise aynen). Kapsam dışıysa null. */
  iceFiltre(c, f) {
    const ilk = f.split('/')[0];
    if (ilk === '+' || ilk === '#') { return f; }
    return this.iceCevir(c, f);
  }

  /** İç konu → istemcinin gördüğü konu. */
  disaCevir(c, k) {
    return c.eski && k.startsWith(ONEK) ? ESKI_ONEK + k.slice(ONEK.length) : k;
  }

  /** Bu kurulum kimliğiyle bağlı, doğrulanmış yönetici/moderatör istemcisi var mı (kendisi hariç)? */
  /** Başkasının konusuna yayın: moda göre geçer (true) ya da atılır (false). Yerel bağlantı ve anons muaftır. */
  sahiplikGecer(c, konu) {
    if (c.yerel || c.app === ANONS_UYGULAMA) { return true; }
    const mod = this.ayar.ownTopics;
    if (mod === 'off') { return true; }
    this.sayac.sahipDusen = (this.sayac.sahipDusen || 0) + 1;
    const simdi = Date.now();
    if (simdi - (c.sahipLog || 0) > SAHIPLIK_LOG_MS) {
      c.sahipLog = simdi;
      this.log.warn(`CB: baskasinin konusuna yayin ${mod === 'enforce' ? 'atildi' : '(yalniz kayit)'} ${c.kimlik || c.id} (${c.ip}) -> ${konu.split('/').slice(0, 2).join('/')}/…`);
    }
    if (mod !== 'enforce') { return true; }
    c.dusen += 1;
    return false;
  }

  /** cb.runtimeFile: yeniden başlatmadan değişen ayarlar (şimdilik yalnız ownTopics). */
  calismaDosyasiOku() {
    const yol = this.ayar.runtimeFile;
    if (!yol) { return; }
    let damga = null;
    try { damga = fs.statSync(yol).mtimeMs; } catch (err) { return; }
    if (damga === this.calismaDamga) { return; }
    this.calismaDamga = damga;
    try {
      const j = JSON.parse(fs.readFileSync(yol, 'utf8'));
      if (j && SAHIPLIK_MODLARI.includes(j.ownTopics) && j.ownTopics !== this.ayar.ownTopics) {
        this.ayar.ownTopics = j.ownTopics;
        this.log.info(`CB: konu sahipligi modu: ${j.ownTopics}`);
      }
      // Eski sürüm (ortak parola) kapısı: true açık, false kapalı. Yeniden başlatmadan değişir; kapanınca bağlı eski
      // sürümler bir sonraki süpürmede (1 sn) düşer. Alan yoksa config.json'daki cb.legacy geçerlidir.
      if (j && typeof j.legacy === 'boolean' && j.legacy !== this.ayar.legacy) {
        this.ayar.legacy = j.legacy;
        this.log.info(`CB: eski surum kapisi ${j.legacy ? 'ACIK' : 'KAPALI (yalniz imzali Digi CB / Digi Voice)'}`);
      }
    } catch (err) {
      this.log.warn(`CB: calisma dosyasi okunamadi: ${err.message}`);
    }
  }

  yoneticiSahibi(id, haric) {
    const c = this.kimlikler.get(`digicbserver-${id}`);
    return c && c !== haric && !c.kapali && (this.yonetici(c) || this.moderator(c)) ? c : null;
  }

  /* ── Özel oda ──────────────────────────────────────────────────────── */

  /** İstemci bu odanın üyesi mi (odanın yöneticisi ya da katılmış davetli)? */
  odaUyesi(c, oda) {
    if (oda === YONETIM_ODASI) { return !!c.iid && this.yonetimUyeler.has(c.iid) && this.yonetimYetkili(c); }
    const o = this.odalar.get(oda);
    if (!o || !c.iid) { return false; }
    if (c.iid === oda) { return !!this.yonetici(c); }
    return o.uyeler.has(c.iid);
  }

  /** Broker → istemci bildirimi: yalnız o kurulumun kendi digicbserver/oz/<kurulum> aboneliğine gider. */
  odaBildir(iid, j) {
    const konu = `${ONEK}oz/${iid}`;
    const yuk = Buffer.from(JSON.stringify(j), 'utf8');
    for (const h of this.istemciler) {
      if (h.iid !== iid || !h.baglandi || h.kapali) { continue; }
      let abone = false;
      for (const f of h.abonelikler.keys()) { if (f === konu) { abone = true; break; } }
      if (abone) { this.gonderSoket(h, wsKare(0x2, mqttPaket(0x30, Buffer.concat([mqttDizgi(this.disaCevir(h, konu)), yuk])))); }
    }
  }

  /** Üyenin saklı özel presence'ı silinir (oda üyelerine "ayrıldı" olarak gider). */
  odaPresenceSil(oda, iid) {
    const konu = `${ONEK}q/${oda}/${iid}`;
    if (this.tutulan.has(konu) || this.odalar.has(oda)) { this.yay(konu, Buffer.alloc(0), 1, true); }
  }

  /** Odayı kapatır: herkese "kapandi" gider, saklı özel presence'lar silinir. */
  odaKapat(oda, neden) {
    const o = this.odalar.get(oda);
    if (!o) { return; }
    if (o.kapanis) { clearTimeout(o.kapanis); o.kapanis = null; }
    for (const iid of o.uyeler) { this.odaPresenceSil(oda, iid); }
    this.odaPresenceSil(oda, oda);
    this.odalar.delete(oda);
    const j = { t: 'kapandi', oda, ch: o.kanal };
    for (const iid of new Set([...o.uyeler, ...o.davetli, oda])) { this.odaBildir(iid, j); }
    this.log.info(`CB: ozel oda kapandi ${oda} (${neden}, ${o.uyeler.size} uye)`);
  }

  /* ── Yönetim Kanalı ────────────────────────────────────────────────── */

  /** Yönetim Kanalı'na girebilir mi: o anda geçerli yönetici ya da moderatör (web yetkisi kalkınca hemen biter). */
  yonetimYetkili(c) {
    return !!c.iid && !c.eski && c.app !== BOT_UYGULAMA && c.app !== ANONS_UYGULAMA && (!!this.yonetici(c) || !!this.moderator(c));
  }

  /** Yönetim Kanalı'ndaki kişi sayısı. Moderatöre gizli yöneticiler sayılmaz (kendisi hariç). */
  yonetimSayi(alici) {
    const hepsi = !!this.yonetici(alici);
    let n = 0;
    for (const h of this.istemciler) {
      if (!h.baglandi || h.kapali || !this.odaUyesi(h, YONETIM_ODASI)) { continue; }
      if (h.gizli && !hepsi && h !== alici) { continue; }
      n += 1;
    }
    return n;
  }

  /** Destekleyen bağlı yönetici / moderatörlere kanaldaki kişi sayısı gider. */
  yonetimDurumYay() {
    for (const h of this.istemciler) {
      if (h.yonetimHazir && h.baglandi && !h.kapali) { this.odaBildir(h.iid, { t: 'durum', oda: YONETIM_ODASI, n: this.yonetimSayi(h) }); }
    }
  }

  yonetimAyril(iid) {
    if (!this.yonetimUyeler.delete(iid)) { return false; }
    this.odaPresenceSil(YONETIM_ODASI, iid);
    return true;
  }

  /** Çağrıyı bir istemciye bildirir (aynı çağrı aynı kuruluma bir kez). */
  yonetimCagriGonder(h) {
    const g = this.yonetimCagri;
    if (!g || g.cagrilan.has(h.iid) || this.yonetimUyeler.has(h.iid) || adIskeleti((this.yonetici(h) || this.moderator(h)).nick) === g.sk) { return false; }
    g.cagrilan.add(h.iid);
    this.odaBildir(h.iid, { t: 'cagri', oda: YONETIM_ODASI, ad: g.ad });
    return true;
  }

  /** Çağırana "geldi" / "redetti" (kişi başına bir kez). Gizli yönetici moderatöre bildirilmez. */
  yonetimYanit(c, tur) {
    const g = this.yonetimCagri;
    if (!g || !g.cagrilan.has(c.iid) || g.bildirilen.has(`${tur}:${c.iid}`) || Date.now() - g.zaman > YONETIM_CAGRI_OMUR_MS) { return; }
    g.bildirilen.add(`${tur}:${c.iid}`);
    if (c.gizli && !g.yon) { return; }
    this.odaBildir(g.iid, { t: tur, oda: YONETIM_ODASI, ad: c.ad || (this.yonetici(c) || this.moderator(c)).nick });
  }

  /** digicbserver/oz/digicb-yonetim denetim yayını. Yetkisize yanıt verilmez. */
  yonetimDenetim(c, tur) {
    if (!c.iid) { c.dusen += 1; return; }
    if (tur === 'hazir') { c.yonetimIstek = true; }
    if (!this.yonetimYetkili(c)) { c.dusen += 1; return; }
    const oda = YONETIM_ODASI;
    if (tur === 'hazir') {
      this.yonetimHazirla(c);
    } else if (tur === 'katil') {
      const yeni = !this.yonetimUyeler.has(c.iid);
      this.yonetimUyeler.add(c.iid);
      this.odaBildir(c.iid, { t: 'katildi', oda, ch: 0, ad: '' });
      if (yeni) {
        this.log.info(`CB: yonetim kanalina girdi ${c.kimlik}`);
        this.yonetimYanit(c, 'geldi');
        this.yonetimDurumYay();
      }
    } else if (tur === 'cik') {
      if (this.yonetimAyril(c.iid)) {
        this.log.info(`CB: yonetim kanalindan cikti ${c.kimlik}`);
        this.yonetimDurumYay();
      }
    } else if (tur === 'red') {
      this.yonetimYanit(c, 'redetti');
    } else if (tur === 'cagir') {
      const simdi = Date.now();
      const g = this.yonetimCagri;
      if (!this.yonetimUyeler.has(c.iid)) { return; }
      if (g && simdi - g.zaman < YONETIM_CAGRI_ARA_MS) {
        this.odaBildir(c.iid, { t: 'bekle', oda, s: Math.ceil((YONETIM_CAGRI_ARA_MS - (simdi - g.zaman)) / 1000) });
        return;
      }
      const y = this.yonetici(c);
      const kisi = y || this.moderator(c);
      this.yonetimCagri = { iid: c.iid, ad: kisi.nick, sk: adIskeleti(kisi.nick), yon: !!y, zaman: simdi, cagrilan: new Set(), bildirilen: new Set() };
      // Sayı kişi (ad) başınadır: aynı kişinin iki cihazı bir sayılır. Moderatöre gizli yöneticiler sayılmaz.
      const adlar = new Set();
      for (const h of this.istemciler) {
        if (!h.yonetimHazir || !h.baglandi || h.kapali || !this.yonetimYetkili(h)) { continue; }
        if (this.yonetimCagriGonder(h) && (y || !h.gizli)) { adlar.add(adIskeleti((this.yonetici(h) || this.moderator(h)).nick)); }
      }
      this.odaBildir(c.iid, { t: 'cagrildi', oda, n: adlar.size });
      this.log.info(`CB: yonetim kanalina cagri ${c.kimlik} (${adlar.size} kisi)`);
    }
  }

  /** Uygulama destekliyor ve yetkili: yetki bildirimi + süren çağrı. */
  yonetimHazirla(c) {
    c.yonetimHazir = true;
    this.odaBildir(c.iid, { t: 'yetki', oda: YONETIM_ODASI, v: 1, n: this.yonetimSayi(c) });
    if (this.yonetimCagri && Date.now() - this.yonetimCagri.zaman < YONETIM_CAGRI_GEC_MS) { this.yonetimCagriGonder(c); }
  }

  /** Web eşitlemesinden sonra: yetkisi kalkan çıkarılır, yetkisi yeni gelen bilgilendirilir. */
  yonetimTazele() {
    let degisti = false;
    for (const h of Array.from(this.istemciler)) {
      if (!h.yonetimIstek || !h.baglandi || h.kapali) { continue; }
      const yetkili = this.yonetimYetkili(h);
      if (yetkili && !h.yonetimHazir) { this.yonetimHazirla(h); }
      if (!yetkili && h.yonetimHazir) {
        h.yonetimHazir = false;
        if (this.yonetimAyril(h.iid)) { degisti = true; }
        this.odaBildir(h.iid, { t: 'kapandi', oda: YONETIM_ODASI, ch: 0 });
        this.odaBildir(h.iid, { t: 'yetki', oda: YONETIM_ODASI, v: 0, n: 0 });
      }
    }
    if (degisti) { this.yonetimDurumYay(); }
  }

  /** digicbserver/oz/<oda> denetim yayını (yönetici ya da davetli). */
  odaDenetim(c, oda, yuk) {
    if (!c.iid || !KIMLIK_RE.test(oda)) { c.dusen += 1; return; }
    let j = null;
    try { j = JSON.parse(yuk.toString('utf8')); } catch (err) { j = null; }
    if (!j || typeof j !== 'object' || typeof j.t !== 'string') { return; }
    if (oda === YONETIM_ODASI) { this.yonetimDenetim(c, j.t); return; }
    const o = this.odalar.get(oda);
    if (c.iid === oda) {
      // Odanın sahibi: yalnız doğrulanmış yönetici.
      if (!this.yonetici(c)) { c.dusen += 1; return; }
      if (j.t === 'ac') {
        const kanal = Number(j.ch);
        if (!Number.isInteger(kanal) || kanal < 1 || kanal > 999) { return; }
        if (o && o.kanal === kanal) {
          if (o.kapanis) { clearTimeout(o.kapanis); o.kapanis = null; }
          o.ad = c.ad || o.ad;
        } else {
          if (o) { this.odaKapat(oda, 'kanal-degisti'); }
          if (this.odalar.size >= ODA_MAKS) { return; }
          this.odalar.set(oda, { kanal, ad: c.ad || '', davetli: new Set(), uyeler: new Set(), kapanis: null });
          this.log.info(`CB: ozel oda acildi ${oda} (kanal ${kanal})`);
        }
        this.odaBildir(oda, { t: 'katildi', oda, ch: kanal, ad: c.ad || '' });
      } else if (j.t === 'davet' && o) {
        const hedef = String(j.id || '');
        if (!KIMLIK_RE.test(hedef) || hedef === oda || o.uyeler.has(hedef)) { return; }
        if (o.davetli.size + o.uyeler.size >= ODA_UYE_MAKS) { return; }
        o.davetli.add(hedef);
        this.odaBildir(hedef, { t: 'davet', oda, ch: o.kanal, ad: c.ad || o.ad });
        this.log.info(`CB: ozel oda daveti ${oda} -> ${hedef}`);
      } else if (j.t === 'kapat') {
        this.odaKapat(oda, 'yonetici-kapatti');
      }
      return;
    }
    // Davetli / üye
    if (j.t === 'katil') {
      if (o && (o.davetli.has(c.iid) || o.uyeler.has(c.iid))) {
        o.davetli.delete(c.iid);
        o.uyeler.add(c.iid);
        this.odaBildir(c.iid, { t: 'katildi', oda, ch: o.kanal, ad: o.ad });
        this.log.info(`CB: ozel odaya katildi ${c.kimlik} (${oda})`);
      } else {
        this.odaBildir(c.iid, { t: 'kapandi', oda, ch: o ? o.kanal : 0 });
      }
    } else if (j.t === 'cik' && o) {
      o.davetli.delete(c.iid);
      if (o.uyeler.has(c.iid)) {
        this.odaPresenceSil(oda, c.iid);
        o.uyeler.delete(c.iid);
        this.log.info(`CB: ozel odadan cikti ${c.kimlik} (${oda})`);
      }
    }
  }

  /** Bağlantı kapandı: üyenin saklı özel presence'ı silinir (üyelik sürer, yeniden bağlanınca katılır);
   *  odanın yöneticisiyse ODA_KAPANIS_MS içinde dönmezse oda kapanır. */
  odaAyrildi(c) {
    if (!c.iid) { return; }
    // Yönetim Kanalı: uygulama yeniden bağlanınca kendisi yine katılır.
    if (!this.kimlikler.has(c.kimlik) && this.yonetimAyril(c.iid)) { this.yonetimDurumYay(); }
    for (const [oda, o] of this.odalar) {
      if (o.uyeler.has(c.iid) && !this.kimlikler.has(c.kimlik)) { this.odaPresenceSil(oda, c.iid); }
    }
    const o = this.odalar.get(c.iid);
    if (o && !o.kapanis && !this.kimlikler.has(c.kimlik)) {
      this.odaPresenceSil(c.iid, c.iid);
      const odaKimlik = c.iid;
      const sahipKimlik = c.kimlik;
      o.kapanis = setTimeout(() => {
        o.kapanis = null;
        // Yönetici bu sürede yeniden bağlandıysa (aynı kimlikle devralma dahil) oda kapanmaz.
        const y = this.kimlikler.get(sahipKimlik);
        if (y && y.baglandi && !y.kapali) { return; }
        this.odaKapat(odaKimlik, 'yonetici-baglanti-yok');
      }, ODA_KAPANIS_MS);
      if (o.kapanis.unref) { o.kapanis.unref(); }
    }
  }

  /**
   * Yönetici dürtmesi: istemcinin kendi "digicbserver/x/<kurulum>" konusuna komut harfi ('u' mandaldan düşür,
   * 'k' kes/engel) gönderilir; uygulama ctl.php'yi hemen sorar (yetki web bayrağındadır).
   */
  durt(c, tur) {
    if (!c.iid || !c.baglandi || c.kapali) { return false; }
    const konu = `${ONEK}x/${c.iid}`;
    let abone = false;
    for (const f of c.abonelikler.keys()) { if (eslesir(f, konu)) { abone = true; break; } }
    if (!abone) { return false; }
    this.gonderSoket(c, wsKare(0x2, mqttPaket(0x30, Buffer.concat([mqttDizgi(this.disaCevir(c, konu)), Buffer.from(tur, 'utf8')]))));
    return true;
  }

  /**
   * Uzaktan takma ad değişikliği (web "rename"): bağlı ve kendi "digicbserver/x/<kurulum>" konusuna abone istemciye
   * "n:<AD>" gönderilir. Teslim edilen bir sonraki eşitlemede web'e bildirilir; aynı değişiklik tekrar gönderilmez
   * (web onayı gecikse bile kullanıcının sonradan kendi seçtiği ad ezilmesin).
   */
  adDegistir(liste) {
    const simdi = Date.now();
    for (const [id, g] of this.web.adGonderim) { if (simdi - g.zaman > 6 * 3600 * 1000) { this.web.adGonderim.delete(id); } }
    for (const x of Array.isArray(liste) ? liste : []) {
      if (!x || typeof x.id !== 'string' || typeof x.nick !== 'string') { continue; }
      const nick = x.nick.trim().slice(0, 24);
      if (!nick || !/^[A-Za-z0-9_-]{8,64}$/.test(x.id)) { continue; }
      const g = this.web.adGonderim.get(x.id);
      if (g && g.nick === nick) { this.web.adTeslim.push({ id: x.id, nick }); continue; }
      for (const c of Array.from(this.istemciler)) {
        if (c.iid !== x.id || !c.baglandi || c.kapali) { continue; }
        if (this.durt(c, `n:${nick}`)) {
          this.web.adGonderim.set(x.id, { nick, zaman: simdi });
          this.web.adTeslim.push({ id: x.id, nick });
          this.log.info(`CB: takma ad degistirildi ${c.kimlik} (${c.ad} -> ${nick})`);
          break;
        }
      }
    }
  }

  /** Mandaldan düşür: istemcinin süren/sonraki 1,5 sn'lik sesi atılır, uygulamaya dürtme gider. */
  dusur(c, yapan = 'yonetici') {
    const simdi = Date.now();
    // Aynı komut hem yöneticinin dürtmesiyle hem web eşitlemesiyle gelir: ikincisi yeni yayını kesmesin.
    if (simdi - c.dusurZaman < DUSUR_TEKRAR_MS) { return; }
    c.dusurZaman = simdi;
    if (c.tx || simdi - c.sonSes < SES_SUSMA_MS) {
      c.kesik = true;
      c.sonSes = simdi;
    }
    this.durt(c, 'u');
    this.log.info(`CB: ${yapan} mandaldan dusurdu ${c.kimlik}`);
  }

  /** Kes: uygulamaya dürtme gider (kesme/engel iletisini web'den alsın), kısa süre sonra bağlantı kapanır. */
  kesDurt(c, neden) {
    if (c.kapali || c.kesiliyor) { return; }
    c.kesiliyor = true;
    if (c.iid && c.app !== 'dcb' && (neden === 'yonetici-kesti' || neden === 'moderator-kesti')) {
      this.web.kesilen.set(c.iid, Date.now() + KESIK_BEKLEME_MS);
    }
    this.durt(c, 'k');
    this.log.info(`CB: istemci dusuruldu ${c.kimlik} (${neden})`);
    const t = setTimeout(() => this.kapat(c, neden, true), KES_GECIKME_MS);
    if (t.unref) { t.unref(); }
  }

  /** Ad bu istemci için yasak mı? (engelli ad ya da yönetici anahtarı olmadan korumalı ad) */
  adYasak(c, ad) {
    if (!ad) { return null; }
    if (this.web.engel.nick.has(String(ad).toUpperCase())) { return 'engelli-ad'; }
    const sk = adIskeleti(ad);
    if (sk && c.app === BOT_UYGULAMA && this.ayar.botAdi === sk) { return null; }   // ad web'de korumalı olsa da botundur
    if (sk && this.ayar.anonsAdlari.has(sk) && c.app !== ANONS_UYGULAMA) { return 'korumali-ad'; }
    if (sk && this.ayar.botAdi === sk && c.app !== BOT_UYGULAMA) { return 'korumali-ad'; }
    if (sk && this.web.korunan.has(sk)) {
      const y = this.yonetici(c);
      if (!y || adIskeleti(y.nick) !== sk) { return 'korumali-ad'; }
    } else if (sk && this.web.modKorunan.has(sk)) {
      const m = this.moderator(c);
      if (!m || adIskeleti(m.nick) !== sk) { return 'korumali-ad'; }
    }
    return null;
  }

  esitle() {
    const w = this.ayar.webSync;
    if (!w || this.web.suruyor) { return; }
    this.web.suruyor = true;
    let bitti = false;
    let teslim = [];
    let uyariTeslim = [];
    let ustuneTeslim = [];
    let botOlay = [];
    let istek = null;
    let sinir = null;
    const son = (veri) => {
      if (bitti) { return; }
      bitti = true;
      if (sinir) { clearTimeout(sinir); sinir = null; }
      this.web.suruyor = false;
      if (veri) {
        this.esitUygula(veri);
        // Botun düşürdüğü yayın: web bayrağı artık hazır, uygulama ctl.php'yi yeniden sorsun (mandalı kendisi de bıraksın).
        for (const o of botOlay) {
          if (o.u) { for (const c of this.istemciler) { if (c.iid === o.id) { this.durt(c, 'u'); } } }
        }
      } else {
        // Başarısız eşitleme: gönderilemeyen teslim onayları kaybolmasın, sonraki istekte yeniden gider.
        if (teslim.length) { this.web.adTeslim = teslim.concat(this.web.adTeslim).slice(-TESLIM_MAKS); }
        if (ustuneTeslim.length) { this.web.ustuneTeslim = ustuneTeslim.concat(this.web.ustuneTeslim).slice(-TESLIM_MAKS); }
        if (botOlay.length) { this.web.botOlay = botOlay.concat(this.web.botOlay).slice(-TESLIM_MAKS); }
        if (uyariTeslim.length) { this.web.uyariTeslim = uyariTeslim.concat(this.web.uyariTeslim).slice(-TESLIM_MAKS); }
      }
    };
    // Toplam süre sınırı: soket zaman aşımı yalnız sessizlikte dolar; bayt bayt damlayan bir yanıt eşitlemeyi
    // süresiz "sürüyor" bırakır ve sonraki eşitlemelerin hepsi atlanırdı.
    sinir = setTimeout(() => {
      sinir = null;
      if (bitti) { return; }
      this.web.hata += 1;
      if (this.web.hata === 1 || this.web.hata % 100 === 0) { this.log.warn('CB: web esitlemesi hatasi: toplam sure asildi'); }
      try { if (istek) { istek.destroy(new Error('toplam sure asildi')); } } catch (err) { /* yok */ }
      son(null);
    }, SYNC_TIMEOUT_MS * 2);
    if (sinir.unref) { sinir.unref(); }
    try {
      const liste = [];
      for (const c of this.istemciler) {
        if (!c.baglandi || c.kapali) { continue; }
        const y = this.yonetici(c);
        const m = this.moderator(c);
        liste.push({ id: c.iid || '', cid: String(c.kimlik || '').slice(0, 64), nick: c.ad || '', ip: c.ip || '',
          ch: c.kanal, md: Number.isInteger(c.mod) ? c.mod : null, tx: c.tx === true, app: c.app || '', admin: y ? y.nick : null, mod: m ? m.nick : null, since: Math.floor(c.kurulan / 1000) });
      }
      teslim = this.web.adTeslim.splice(0);
      uyariTeslim = this.web.uyariTeslim.splice(0);
      ustuneTeslim = this.web.ustuneTeslim.splice(0);
      botOlay = this.web.botOlay.splice(0);
      const gonderilen = { feat: ['chban'], clients: liste };
      if (ustuneTeslim.length) { gonderilen.talkover = ustuneTeslim; }
      if (botOlay.length) { gonderilen.bot_events = botOlay; }
      if (teslim.length) { gonderilen.rename_done = teslim; }
      if (uyariTeslim.length) { gonderilen.chnotice_done = uyariTeslim; }
      const govde = Buffer.from(JSON.stringify(gonderilen), 'utf8');
      const u = new URL(w.url);
      istek = https.request({
        hostname: u.hostname, port: u.port || 443, path: u.pathname + u.search, method: 'POST',
        headers: { 'Content-Type': 'application/json', 'Content-Length': govde.length,
          'X-Broker-Token': w.token, 'User-Agent': 'dvpx-cb-broker' },
        timeout: SYNC_TIMEOUT_MS,
      }, (yanit) => {
        const parcalar = [];
        let boy = 0;
        yanit.on('data', (d) => { boy += d.length; if (boy <= 1024 * 1024) { parcalar.push(d); } });
        yanit.on('end', () => {
          let j = null;
          try { j = JSON.parse(Buffer.concat(parcalar).toString('utf8')); } catch (err) { j = null; }
          if (yanit.statusCode !== 200 || !j || j.ok !== true) {
            this.web.hata += 1;
            if (this.web.hata === 1 || this.web.hata % 100 === 0) {
              this.log.warn(`CB: web esitlemesi basarisiz (HTTP ${yanit.statusCode})`);
            }
            return son(null);
          }
          this.web.hata = 0;
          return son(j);
        });
        yanit.on('error', () => son(null));
      });
      istek.on('timeout', () => { istek.destroy(new Error('zaman asimi')); });
      istek.on('error', (err) => {
        this.web.hata += 1;
        if (!bitti && (this.web.hata === 1 || this.web.hata % 100 === 0)) {
          this.log.warn(`CB: web esitlemesi hatasi: ${err.message}`);
        }
        son(null);
      });
      istek.end(govde);
    } catch (err) {
      this.log.warn(`CB: web esitlemesi istisnasi: ${err.message}`);
      son(null);
    }
  }

  /**
   * Web eşitlemesinin kalıcı kısmını (engeller, korumalı adlar, yöneticiler, moderatörler, susturma, kanal
   * kısıtlaması, kanal uyarısı ayarı) diske yazar. Tek seferlik komutlar (kes, düşür, mesaj, ad değişikliği,
   * elle uyarı) yazılmaz. Dosya ayarlanmamışsa ya da yazılamıyorsa sessizce geçilir (bir kez uyarır).
   */
  webOnbellekYaz(j) {
    const w = this.ayar.webSync;
    if (!w || !w.cacheFile || this.web.onbellekYukleniyor) { return; }
    const kalici = { ok: true, blocks: j.blocks, protected: j.protected, admins: j.admins,
      mod_protected: j.mod_protected, mods: j.mods, mutes: j.mutes, chlocks: j.chlocks, chopen: j.chopen, chbans: j.chbans, roles: j.roles };
    if (j.chnotice && typeof j.chnotice === 'object' && !Array.isArray(j.chnotice)) {
      const { send, ...kalan } = j.chnotice;
      kalici.chnotice = kalan;
    }
    let metin;
    try { metin = JSON.stringify(kalici); } catch (err) { return; }
    const simdi = Date.now();
    if (metin === this.web.onbellekMetin || simdi - (this.web.onbellekZaman || 0) < WEB_ONBELLEK_ARA_MS) { return; }
    this.web.onbellekMetin = metin;
    this.web.onbellekZaman = simdi;
    fs.writeFile(w.cacheFile, metin, { mode: 0o600 }, (err) => {
      if (err && !this.web.onbellekUyari) {
        this.web.onbellekUyari = true;
        this.log.warn(`CB: web esitleme onbellegi yazilamadi: ${err.message}`);
      }
    });
  }

  /** Başlangıç: web'e ulaşılana dek son bilinen engeller / korumalı adlar / yöneticiler önbellekten yüklenir. */
  webOnbellekOku() {
    const w = this.ayar.webSync;
    if (!w || !w.cacheFile) { return; }
    let j = null;
    try {
      j = JSON.parse(fs.readFileSync(w.cacheFile, 'utf8'));
    } catch (err) {
      if (err.code !== 'ENOENT') { this.log.warn(`CB: web esitleme onbellegi okunamadi: ${err.message}`); }
      return;
    }
    if (!j || typeof j !== 'object' || j.ok !== true) { return; }
    this.web.onbellekYukleniyor = true;
    try { this.esitUygula(j); } finally { this.web.onbellekYukleniyor = false; }
    this.web.tamam = false;   // gerçek eşitleme henüz yapılmadı
    try { this.web.onbellekMetin = JSON.stringify(j); } catch (err) { /* yok */ }
    this.log.info(`CB: web esitleme onbellegi yuklendi (${this.web.engel.install.size + this.web.engel.nick.size + this.web.engel.ip.size} engel, ${this.web.korunan.size} korumali ad, ${this.web.yoneticiler.size} yonetici)`);
  }

  esitUygula(j) {
    try {
      const dizi = (v) => (Array.isArray(v) ? v.map(String) : []);
      const b = j.blocks || {};
      this.web.engel = { install: new Set(dizi(b.install)), nick: new Set(dizi(b.nick).map((x) => x.toUpperCase())),
        ip: new Set(dizi(b.ip)) };
      this.web.korunan = new Set(dizi(j.protected));
      const yon = new Map();
      for (const y of Array.isArray(j.admins) ? j.admins : []) {
        if (y && typeof y.h === 'string' && typeof y.id === 'string') { yon.set(y.h, { nick: String(y.nick || ''), id: y.id }); }
      }
      this.web.yoneticiler = yon;
      this.web.modKorunan = new Set(dizi(j.mod_protected));
      const mod = new Map();
      for (const m of Array.isArray(j.mods) ? j.mods : []) {
        if (m && typeof m.h === 'string' && typeof m.id === 'string') {
          // s: yetki alanı. Alan varsa ama bozuksa hiçbir kanalda yetkili sayılmaz.
          const s = m.s === undefined || m.s === null ? null
            : new Set((Array.isArray(m.s) ? m.s : []).filter((r) => Array.isArray(r)).map((r) => Number(r[0]) * 8 + Number(r[1])));
          mod.set(m.h, { nick: String(m.nick || ''), id: m.id, p: new Set(dizi(m.p)), s });
        }
      }
      this.web.modlar = mod;
      // Susturma: alan yoksa (eski web) önceki liste korunur
      if (j.mutes && typeof j.mutes === 'object' && !Array.isArray(j.mutes)) {
        const onceki = new Set(Array.from(this.istemciler).filter((c) => c.baglandi && !c.kapali && this.susturuldu(c)));
        const ss = new Map();
        for (const [id, t] of Object.entries(j.mutes)) {
          if (/^[A-Za-z0-9_-]{8,64}$/.test(id) && Number.isFinite(Number(t))) { ss.set(id, Number(t) > 0 ? Number(t) * 1000 : 0); }
        }
        this.web.sessiz = ss;
        for (const c of this.istemciler) {
          if (!c.baglandi || c.kapali) { continue; }
          const simdi = this.susturuldu(c);
          if (simdi !== onceki.has(c)) {
            this.log.info(`CB: ${simdi ? 'susturuldu' : 'susturma kalkti'} ${c.kimlik}`);   // presence aşağıda (txGizli) yenilenir
          }
        }
      }
      // Rozet listesi (yönetici / moderatör / SupMod): değişince k/2 abonelerine hemen dağıtılır
      if (j.roles && typeof j.roles === 'object' && Array.isArray(j.roles.a) && j.roles.m && typeof j.roles.m === 'object') {
        const rm = {};
        for (const [ad, v] of Object.entries(Array.isArray(j.roles.m) ? {} : j.roles.m).slice(0, 500)) { rm[String(ad).slice(0, 40)] = String(v).slice(0, 12); }
        const yeni = { a: j.roles.a.slice(0, 100).map((x) => String(x).slice(0, 40)), m: rm };
        if (JSON.stringify(yeni) !== JSON.stringify(this.web.roller)) {
          this.web.roller = yeni;
          this.log.info(`CB: rozet listesi guncellendi (${yeni.a.length} yonetici, ${Object.keys(rm).length} moderator)`);
          if (!Array.isArray(j.chlocks)) { this.web.kisitYuk = this.kisitMetni(this.web.kisit); for (const alici of this.alicilar(KISIT_FILTRE).keys()) { this.kisitGonder(alici); } }
        }
      }
      // Kanal kısıtlaması: alan yoksa (eski web) önceki liste korunur
      if (Array.isArray(j.chlocks)) {
        const ks = new Map();
        for (const r of j.chlocks) {
          if (!Array.isArray(r)) { continue; }
          const ch = Number(r[0]);
          const md = Number(r[1]);
          const f = Number(r[2]) & (KISIT_TX | KISIT_RX | KISIT_AFAD);
          if (Number.isInteger(ch) && ch >= 1 && ch <= KANAL_MAKS && Number.isInteger(md) && md >= 0 && md <= 4
              && (f & (KISIT_TX | KISIT_RX)) !== 0) { ks.set(ch * 8 + md, f); }
        }
        // Açık kanallar (web "chopen"): kapalı kanal TX + RX kapalı sayılır; yönetici muafiyeti aynı.
        const acik = Array.isArray(j.chopen) && j.chopen.length === 5 && j.chopen.every((x) => typeof x === 'string' && /^[012]{1,999}$/.test(x) && x.includes('1'))
          ? j.chopen : null;
        this.web.acikKanal = acik;
        if (acik) {
          for (let md = 0; md < 5; md += 1) {
            // İlk 80'den eksik olanlar da yazılır: eski sürümler silinen kanalda kısıtlı bandı görsün.
            for (let ch = 1; ch <= Math.max(80, acik[md].length); ch += 1) {
              const d = acik[md][ch - 1] || '2';
              if (d === '2') { ks.set(ch * 8 + md, KISIT_TX | KISIT_RX | KISIT_KAPALI | KISIT_YOK); }
              else if (d === '0') { ks.set(ch * 8 + md, (ks.get(ch * 8 + md) || 0) | KISIT_TX | KISIT_RX | KISIT_KAPALI); }
            }
          }
        }
        this.web.kisit = ks;
        const yeni = this.kisitMetni(ks);
        if (yeni !== this.web.kisitYuk) {
          this.web.kisitYuk = yeni;
          this.log.info(`CB: kanal kisitlamasi guncellendi (${ks.size} kanal+mod)`);
          for (const alici of this.alicilar(KISIT_FILTRE).keys()) { this.kisitGonder(alici); }
        }
      }
      // Kanal engeli: alan yoksa (eski web) önceki liste korunur
      if (j.chbans && typeof j.chbans === 'object' && !Array.isArray(j.chbans)) {
        const ke = new Map();
        for (const [id, l] of Object.entries(j.chbans)) {
          if (!/^[A-Za-z0-9_-]{8,64}$/.test(id) || !Array.isArray(l)) { continue; }
          const m = new Map();
          for (const r of l) {
            if (!Array.isArray(r)) { continue; }
            const [ch, md, tur, bitis] = r.map(Number);
            if (!Number.isInteger(ch) || ch < 1 || ch > KANAL_MAKS || !Number.isInteger(md) || md < 0 || md > 4
                || (tur !== 1 && tur !== 2) || !Number.isFinite(bitis)) { continue; }
            const e = m.get(ch * 8 + md) || {};
            const ad = tur === 1 ? 'sus' : 'eng';
            const t = bitis > 0 ? bitis * 1000 : 0;
            if (e[ad] === undefined || (e[ad] !== 0 && (t === 0 || t > e[ad]))) { e[ad] = t; }   // en uzunu geçerli
            m.set(ch * 8 + md, e);
          }
          if (m.size) { ke.set(id, m); }
        }
        this.web.kanalEngel = ke;
      }
      // Süresi dolan / yeni başlayan kanal engeli: kişinin kısıt bandı ve diğerlerine görünen TX'i güncellenir
      this.kisitTazele();
      for (const c of this.istemciler) {
        if (!c.baglandi || c.kapali) { continue; }
        const g = this.txGizli(c);
        if (g !== (c.txGizliSon === true)) {
          c.txGizliSon = g;
          if (c.tx || c.sstv) { this.presenceYenile(c); }
        }
      }
      // Kanal uyarısı: alan yoksa (eski web) önceki ayar korunur
      if (j.chnotice && typeof j.chnotice === 'object' && !Array.isArray(j.chnotice)) { this.uyariUygula(j.chnotice); }
      this.web.tamam = true;
      this.webOnbellekYaz(j);
      this.yonetimTazele();

      this.adDegistir(j.rename);
      const kes = new Set(dizi(j.kick));
      const dusur = new Set(dizi(j.unlatch));
      const mesaj = new Set(dizi(j.msg));
      for (const c of Array.from(this.istemciler)) {
        if (!c.baglandi || c.kapali) { continue; }
        // Mandaldan düşür: süren yayın kesilir, uygulama dürtülür (TX'i kendisi de bırakır).
        if (c.iid && dusur.has(c.iid)) { this.dusur(c); }
        // Kişiye özel yönetici mesajı bekliyor: uygulama dürtülür, msg.php'den hemen alır.
        if (c.iid && mesaj.has(c.iid)) { this.durt(c, 'm'); }
        let neden = null;
        if (c.iid && kes.has(c.iid)) { neden = 'yonetici-kesti'; }
        else if (c.iid && this.web.engel.install.has(c.iid)) { neden = 'engelli-kurulum'; }
        else if (c.ip && this.web.engel.ip.has(c.ip)) { neden = 'engelli-ip'; }
        else { neden = this.adYasak(c, c.ad); }
        if (neden) { this.kesDurt(c, neden); }
      }
    } catch (err) {
      this.log.warn(`CB: esitleme yaniti islenemedi: ${err.message}`);
    }
  }

  /* ── Bağlantı kabulü ───────────────────────────────────────────────── */

  /**
   * Demultiplexer tarafından çağrılır. `ilk` ilk okunmuş baytlardır ("GET " ile
   * başlar); soket henüz hiçbir veri tüketmemiştir.
   */
  kabulEt(soket, ilk) {
    try {
      if (this.istemciler.size >= this.ayar.maxClients) {
        this.log.warn(`CB: kapasite dolu (${this.istemciler.size}/${this.ayar.maxClients})`);
        soket.end('HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n');
        return;
      }
      const ip = ipYaz(soket.remoteAddress);
      const yerel = /^(127\.|::1$)/.test(ip);
      const sy = this.ipSayac.get(ip) || { toplam: 0, bekleyen: 0 };
      if (!yerel && (sy.toplam >= this.ayar.maxPerIp || sy.bekleyen >= IP_BEKLEYEN_MAKS)) {
        const simdi = Date.now();
        if (simdi - this.ipLog > 5000) {
          this.ipLog = simdi;
          this.log.warn(`CB: adres siniri asildi, baglanti reddedildi (${ip}, ${sy.toplam} bagli, ${sy.bekleyen} bekleyen)`);
        }
        soket.end('HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n');
        return;
      }
      sy.toplam += 1;
      sy.bekleyen += 1;
      this.ipSayac.set(ip, sy);
      const c = {
        id: this.sonrakiId++,
        ipSayildi: true,
        ipBekliyor: true,
        soket,
        kurulan: Date.now(),
        gorulen: Date.now(),
        ws: false,         // WebSocket el sıkışması tamam mı
        el: Buffer.alloc(0),
        wsTampon: Buffer.alloc(0),
        wsParca: false,    // parçalı mesaj devam ediyor mu
        mqtt: Buffer.alloc(0),
        baglandi: false,   // MQTT CONNECT kabul edildi mi
        kapali: false,
        kimlik: null,
        anahtar: 0,
        abonelikler: new Map(),   // filtre -> verilen QoS (0 veya 1)
        yerel,                    // loopback (anons, köprü, sınamalar): adres ve tutulan mesaj kotası uygulanmaz
        tutKonular: new Set(),    // bu bağlantının depoya yazdığı tutulan konular
        vasiyet: null,            // { konu, yuk, qos, tut }
        yayinPencere: 0,
        yayinSayi: 0,
        dusen: 0,
        elZamanAsimi: null,
        ip,
        iid: null,          // "digicbserver-<id>" istemci kimliğinden kurulum kimliği
        eski: false,        // geçiş: eski sürüm (eski parola + eski konu öneki)
        app: '',            // 'dcb' Digi CB, 'dv' Digi Voice, 'eski' eski sürüm
        etkilesimSon: 0,    // son Digi CB etkileşimi (digicbserver/e) zamanı, ms
        ad: '',             // presence'taki takma ad
        kanal: null,
        tx: false,
        yoneticiHash: null, // MQTT parolasındaki yönetici anahtarının SHA-256 özeti
        kesik: false,       // mandaldan düşürüldü: yayın bitene kadar ses atılır
        kesiliyor: false,
        dusurZaman: 0,   // yönetici kesti: dürtme gönderildi, bağlantı birazdan kapanacak
        sonSes: 0,
        ustune: false,   // presence "ovr": yönetici "Üstüne konuş" (yalnız doğrulanmış yöneticide etkili)
        breakZaman: 0,   // son "Break, break" bildirimi (bipi meşgul kanala geçebilsin)
        sstv: false,     // presence "sst": SSTV resmi gönderiyor (kanal kilidine katılmaz)
        kilitLog: 0,
      };
      this.istemciler.add(c);

      try { soket.setNoDelay(true); } catch (err) { /* yok */ }
      c.elZamanAsimi = setTimeout(() => this.kapat(c, 'el-sikisma-zaman-asimi', false), EL_SIKISMA_MS);
      if (c.elZamanAsimi.unref) { c.elZamanAsimi.unref(); }

      soket.on('data', (d) => this.veri(c, d));
      soket.on('error', () => this.kapat(c, 'soket-hatasi', true));
      soket.on('close', () => this.kapat(c, 'soket-kapandi', true));
      // Sniff 'readable' ile okudu; 'data' dinleyicisi akışı kendiliğinden
      // başlatmaz (flowing=false iken). Açıkça başlatıyoruz.
      if (soket.readableFlowing !== true) { soket.resume(); }

      this.veri(c, ilk);
    } catch (err) {
      this.log.warn(`CB: kabul hatasi / accept error: ${err.message}`);
      try { soket.destroy(); } catch (e) { /* yok */ }
    }
  }

  veri(c, d) {
    if (c.kapali || !d || d.length === 0) { return; }
    try {
      if (!c.ws) {
        c.el = c.el.length ? Buffer.concat([c.el, d]) : d;
        const son = c.el.indexOf('\r\n\r\n');
        if (son < 0) {
          if (c.el.length > MAX_HEADER) { this.http(c, 431, 'basliklar cok buyuk'); }
          return;
        }
        const bas = c.el.subarray(0, son).toString('latin1');
        const artik = c.el.subarray(son + 4);
        c.el = Buffer.alloc(0);
        if (!this.el(c, bas)) { return; }
        if (artik.length) { this.wsVeri(c, artik); }
        return;
      }
      this.wsVeri(c, d);
    } catch (err) {
      this.log.warn(`CB: istemci #${c.id} hatasi / client error: ${err.message}`);
      this.kapat(c, 'istisna', true);
    }
  }

  /* ── WebSocket el sıkışması (RFC 6455 §4.2) ─────────────────────────── */

  el(c, bas) {
    const satirlar = bas.split('\r\n');
    const ilk = satirlar[0].split(' ');
    if (ilk.length < 3 || ilk[0] !== 'GET' || ilk[2] !== 'HTTP/1.1') {
      this.http(c, 400, 'gecersiz istek satiri');
      return false;
    }
    const h = {};
    for (let i = 1; i < satirlar.length; i += 1) {
      const k = satirlar[i].indexOf(':');
      if (k < 0) { continue; }
      const ad = satirlar[i].slice(0, k).trim().toLowerCase();
      const deger = satirlar[i].slice(k + 1).trim();
      h[ad] = h[ad] ? `${h[ad]},${deger}` : deger;
    }

    if (!/(^|,)\s*websocket\s*(,|$)/i.test(h.upgrade || '')) {
      this.http(c, 426, 'WebSocket yukseltmesi gerekli / WebSocket upgrade required');
      return false;
    }
    if (!/(^|,)\s*upgrade\s*(,|$)/i.test(h.connection || '')) {
      this.http(c, 400, 'Connection: Upgrade eksik');
      return false;
    }
    const anahtar = h['sec-websocket-key'] || '';
    if (!/^[A-Za-z0-9+/]{22}==$/.test(anahtar)) {
      this.http(c, 400, 'Sec-WebSocket-Key gecersiz');
      return false;
    }
    if ((h['sec-websocket-version'] || '') !== '13') {
      this.http(c, 426, 'Upgrade Required', 'Sec-WebSocket-Version: 13\r\n');
      return false;
    }

    // Yol serbest: herhangi bir yol kabul edilir. Alt protokol "mqtt" istenmişse
    // yankılanır; istenmemişse yine de kabul edilir (lenient).
    const altProtokoller = (h['sec-websocket-protocol'] || '').split(',').map((s) => s.trim());
    const mqttIstendi = altProtokoller.includes('mqtt');
    const kabul = crypto.createHash('sha1').update(anahtar + WS_GUID).digest('base64');

    c.ws = true;
    if (c.elZamanAsimi) { clearTimeout(c.elZamanAsimi); c.elZamanAsimi = null; }
    c.soket.write('HTTP/1.1 101 Switching Protocols\r\n'
      + 'Upgrade: websocket\r\n'
      + 'Connection: Upgrade\r\n'
      + `Sec-WebSocket-Accept: ${kabul}\r\n`
      + (mqttIstendi ? 'Sec-WebSocket-Protocol: mqtt\r\n' : '')
      + '\r\n');
    c.elZamanAsimi = setTimeout(() => this.kapat(c, 'connect-zaman-asimi', false), CONNECT_MS);
    if (c.elZamanAsimi.unref) { c.elZamanAsimi.unref(); }
    return true;
  }

  http(c, kod, mesaj, ekBaslik) {
    this.log.debug(`CB: el sikisma reddedildi #${c.id} ${kod} ${mesaj}`);
    try {
      c.soket.end(`HTTP/1.1 ${kod} ${mesaj}\r\n${ekBaslik || ''}Connection: close\r\nContent-Length: 0\r\n\r\n`);
    } catch (err) { /* yok */ }
    c.kapali = true;
    if (c.elZamanAsimi) { clearTimeout(c.elZamanAsimi); c.elZamanAsimi = null; }
    this.istemciler.delete(c);
    // Adres sayacı burada bırakılır: kapat() "zaten kapalı" diye hemen döner. Bırakılmazsa WebSocket olmayan
    // her istek o adresin sayacını kalıcı artırır; 20 istekten sonra adresin tüm kullanıcıları 503 alır.
    this.ipBekleyenBitti(c);
    if (c.ipSayildi) {
      c.ipSayildi = false;
      const sy = this.ipSayac.get(c.ip);
      if (sy) { sy.toplam -= 1; if (sy.toplam <= 0) { this.ipSayac.delete(c.ip); } }
    }
    setTimeout(() => { try { c.soket.destroy(); } catch (e) { /* yok */ } }, 1000).unref();
  }

  /* ── WebSocket çerçeveleme (istemci → sunucu, maskeli) ─────────────── */

  wsVeri(c, d) {
    c.wsTampon = c.wsTampon.length ? Buffer.concat([c.wsTampon, d]) : d;
    for (;;) {
      if (c.kapali) { return; }
      const b = c.wsTampon;
      if (b.length < 2) { return; }

      if (b[0] & 0x70) { this.wsKapat(c, 1002, 'RSV biti'); return; }
      const fin = (b[0] & 0x80) !== 0;
      const op = b[0] & 0x0f;
      const maskeli = (b[1] & 0x80) !== 0;
      let uzunluk = b[1] & 0x7f;
      let p = 2;

      if (!maskeli) { this.wsKapat(c, 1002, 'maskesiz cerceve'); return; }
      if (uzunluk === 126) {
        if (b.length < 4) { return; }
        uzunluk = b.readUInt16BE(2);
        p = 4;
      } else if (uzunluk === 127) {
        if (b.length < 10) { return; }
        if (b.readUInt32BE(2) !== 0 || b.readUInt32BE(6) > MAX_FRAME) {
          this.wsKapat(c, 1009, 'cerceve cok buyuk');
          return;
        }
        uzunluk = b.readUInt32BE(6);
        p = 10;
      }
      if (uzunluk > MAX_FRAME) { this.wsKapat(c, 1009, 'cerceve cok buyuk'); return; }
      if (op >= 0x8 && (!fin || uzunluk > 125)) { this.wsKapat(c, 1002, 'kontrol cercevesi'); return; }
      if (b.length < p + 4 + uzunluk) { return; }

      const maske = b.subarray(p, p + 4);
      p += 4;
      const yuk = Buffer.allocUnsafe(uzunluk);
      for (let i = 0; i < uzunluk; i += 1) { yuk[i] = b[p + i] ^ maske[i & 3]; }
      c.wsTampon = b.subarray(p + uzunluk);

      // Parçalı mesaj durumu
      if (op === 0x0) {
        if (!c.wsParca) { this.wsKapat(c, 1002, 'devam cercevesi beklenmiyordu'); return; }
        if (fin) { c.wsParca = false; }
      } else if (op === 0x1 || op === 0x2) {
        if (c.wsParca) { this.wsKapat(c, 1002, 'parcali mesaj icinde yeni veri'); return; }
        if (!fin) { c.wsParca = true; }
      }

      if (op === 0x0 || op === 0x1 || op === 0x2) {
        // MQTT bir bayt akışıdır; WebSocket mesaj sınırları paket sınırı değildir.
        c.mqtt = c.mqtt.length ? Buffer.concat([c.mqtt, yuk]) : yuk;
        if (c.mqtt.length > MAX_MQTT_TAMPON) { this.wsKapat(c, 1009, 'MQTT tamponu tasti'); return; }
        this.mqttVeri(c);
      } else if (op === 0x8) {
        // İstemci kapatma istedi: aynı kodla yanıtla ve soketi kapat.
        this.kapat(c, 'ws-kapat', true, Buffer.from(yuk.subarray(0, 2)));
        return;
      } else if (op === 0x9) {
        this.gonderSoket(c, wsKare(0xa, yuk));
      }
      // 0xA (pong) yok sayılır.
    }
  }

  wsKapat(c, kod, neden) {
    this.log.debug(`CB: #${c.id} WebSocket hatasi: ${neden}`);
    const k = Buffer.alloc(2);
    k.writeUInt16BE(kod, 0);
    this.kapat(c, `ws-${kod}`, true, k);
  }

  gonderSoket(c, kare) {
    if (c.kapali) { return; }
    // Okumayan istemcinin tamponu sınırsız büyümesin: sınırı aşan bağlantı düşürülür.
    if (c.soket.writableLength > TIKANMA_KES) {
      this.log.warn(`CB: istemci okumuyor, dusuruldu ${c.kimlik || c.id} (${c.ip})`);
      this.kapat(c, 'tikanma', true);
      return;
    }
    try { c.soket.write(kare); } catch (err) { this.kapat(c, 'yazma-hatasi', true); }
  }

  /* ── MQTT çerçeveleme ──────────────────────────────────────────────── */

  mqttVeri(c) {
    const b = c.mqtt;
    let ofs = 0;
    while (b.length - ofs >= 2) {
      if (c.kapali) { return; }
      const baslik = b[ofs];
      let p = ofs + 1;
      let uzunluk = 0;
      let carpan = 1;
      let tam = false;
      for (let k = 0; k < 4; k += 1) {
        if (p >= b.length) { break; }
        const x = b[p];
        p += 1;
        uzunluk += (x & 0x7f) * carpan;
        carpan *= 128;
        if ((x & 0x80) === 0) { tam = true; break; }
      }
      if (!tam) {
        if (b.length - ofs >= 5) { throw new Error('MQTT kalan uzunluk bozuk'); }
        break;
      }
      if (uzunluk > MAX_MQTT_PAKET) { throw new Error('MQTT paketi cok buyuk'); }
      if (b.length - p < uzunluk) { break; }
      const govde = b.subarray(p, p + uzunluk);
      ofs = p + uzunluk;
      c.gorulen = Date.now();
      this.mqttIsle(c, baslik >> 4, baslik & 0x0f, govde);
    }
    c.mqtt = ofs ? Buffer.from(b.subarray(ofs)) : b;
  }

  mqttIsle(c, tip, bayrak, govde) {
    if (c.kapali) { return; }
    if (!c.baglandi && tip !== MQTT.CONNECT) { throw new Error('ilk paket CONNECT degil'); }

    switch (tip) {
      case MQTT.CONNECT: return this.connect(c, govde);
      case MQTT.PUBLISH: return this.yayinAl(c, bayrak, govde);
      case MQTT.SUBSCRIBE: return this.abonele(c, bayrak, govde);
      case MQTT.UNSUBSCRIBE: return this.aboneligiBitir(c, bayrak, govde);
      case MQTT.PINGREQ: return this.gonder(c, Buffer.from([0xd0, 0x00]));
      case MQTT.DISCONNECT:
        // Temiz çıkış: vasiyet yayınlanmaz.
        c.vasiyet = null;
        return this.kapat(c, 'disconnect', false);
      default:
        throw new Error(`desteklenmeyen MQTT tipi ${tip}`);
    }
  }

  /* ── CONNECT ───────────────────────────────────────────────────────── */

  connect(c, govde) {
    if (c.baglandi) { throw new Error('ikinci CONNECT'); }
    const ad = dizgiOku(govde, 0);
    let p = ad.p;
    if (p + 4 > govde.length) { throw new Error('CONNECT kisa'); }
    const seviye = govde[p];
    const bayrak = govde[p + 1];
    const surVal = govde.readUInt16BE(p + 2);
    p += 4;

    if (ad.s !== 'MQTT' || seviye !== 4) { return this.connack(c, 1, true); }
    if (bayrak & 0x01) { throw new Error('CONNECT ayrilmis bit'); }

    const vasiyetVar = (bayrak & 0x04) !== 0;
    const vasiyetQos = (bayrak >> 3) & 0x03;
    const vasiyetTut = (bayrak & 0x20) !== 0;
    const kullaniciVar = (bayrak & 0x80) !== 0;
    const parolaVar = (bayrak & 0x40) !== 0;
    if (vasiyetQos === 3) { throw new Error('vasiyet QoS 3'); }
    if (parolaVar && !kullaniciVar) { throw new Error('parola kullanici olmadan'); }

    const kimlik = dizgiOku(govde, p);
    p = kimlik.p;

    let vasiyet = null;
    if (vasiyetVar) {
      const konu = dizgiOku(govde, p);
      p = konu.p;
      if (p + 2 > govde.length) { throw new Error('vasiyet yuku eksik'); }
      const n = govde.readUInt16BE(p);
      p += 2;
      if (p + n > govde.length) { throw new Error('vasiyet yuku tasiyor'); }
      vasiyet = { konu: konu.s, yuk: Buffer.from(govde.subarray(p, p + n)), qos: vasiyetQos, tut: vasiyetTut };
      p += n;
    }

    let kullanici = null;
    let parola = null;
    if (kullaniciVar) {
      const k = dizgiOku(govde, p);
      kullanici = k.s;
      p = k.p;
    }
    if (parolaVar) {
      const k = dizgiOku(govde, p);
      parola = k.s;
      p = k.p;
    }

    if (!kimlik.s) { return this.connack(c, 2, true); }
    if (!kullaniciVar) { return this.connack(c, 5, true); }
    // Yönetici: "<parola>|<64 hex anahtar>" / admin clients append their token
    let duzParola = parola;
    let yoneticiHash = null;
    if (parola !== null) {
      const m = /^(.*)\|([a-f0-9]{64})$/.exec(parola);
      if (m) {
        duzParola = m[1];
        yoneticiHash = crypto.createHash('sha256').update(m[2]).digest('hex');
      }
    }
    // Digi CB / Digi Voice: kullanıcı "digicbserver", parola "dcbs1.<uygulama>.<HMAC hex>",
    // istemci kimliği "digicbserver-<kurulum>". İmza istemci kimliğine bağlıdır (başka kurulumda geçmez).
    const yeni = /^dcbs1\.(dcb|dv|anons|bot)\.([a-f0-9]{64})$/.exec(duzParola === null ? '' : duzParola);
    if (yeni) {
      const anahtar = this.ayar.appKeys[yeni[1]];
      const kimlikTamam = kimlik.s.startsWith(KIMLIK_ONEK) && KIMLIK_RE.test(kimlik.s.slice(KIMLIK_ONEK.length));
      const imzaTamam = !!anahtar && sabitEsit(yeni[2], uygulamaImzasi(anahtar, kimlik.s));
      const kullaniciTamam = sabitEsit(kullanici, YENI_KULLANICI);
      if (!kimlikTamam || !imzaTamam || !kullaniciTamam) {
        this.log.warn(`CB: gecersiz uygulama imzasi (istemci #${c.id}, kimlik ${kimlik.s}, ${c.ip})`);
        return this.connack(c, 4, true);
      }
      if ((yeni[1] === ANONS_UYGULAMA || yeni[1] === BOT_UYGULAMA) && !/^(127\.|::1$)/.test(c.ip || '')) {
        this.log.warn(`CB: ${yeni[1]} kimligi yalniz yerelden baglanir (istemci #${c.id}, ${c.ip})`);
        return this.connack(c, 5, true);
      }
      c.app = yeni[1];
      c.eski = false;
    } else {
      // Eski sürüm: ortak parola (geçiş süresince).
      const kullaniciTamam = sabitEsit(kullanici, this.ayar.user);
      const parolaTamam = duzParola !== null && sabitEsit(duzParola, this.ayar.password);
      if (!kullaniciTamam || !parolaTamam) {
        this.log.warn(`CB: yanlis kullanici/parola (istemci #${c.id}, kimlik ${kimlik.s}, ${c.ip})`);
        return this.connack(c, 4, true);
      }
      if (!this.eskiIzinli()) {
        this.log.info(`CB: eski surum reddedildi (gecis bitti) ${kimlik.s} (${c.ip})`);
        return this.connack(c, 5, true);
      }
      // Eski sürüm yeni kimlik önekini kullanamaz (yeni sürüm kurulumlarını düşüremesin).
      if (kimlik.s.startsWith(KIMLIK_ONEK)) { return this.connack(c, 2, true); }
      c.app = 'eski';
      c.eski = true;
    }

    c.iid = kurulumKimligi(kimlik.s);
    // İç kimlik: eski sürümün "eski-önek-<kurulum>" kimliği de "digicbserver-<kurulum>" olarak tutulur.
    if (c.iid) { kimlik.s = KIMLIK_ONEK + c.iid; }
    // Vasiyet konusu iç öneke çevrilir; kapsam dışıysa vasiyet yok sayılır.
    if (vasiyet) {
      const vk = konuGecerli(vasiyet.konu) ? this.iceCevir(c, vasiyet.konu) : null;
      vasiyet = vk ? { ...vasiyet, konu: vk } : null;
      // Vasiyet yönetim denetiminden geçmeden yayınlanır: yönetim / kişiye özel konulara ve başkasının
      // konusuna vasiyet bırakılamaz (yoksa sıradan istemci "kes" komutunu vasiyetle gönderebilirdi).
      if (vasiyet) {
        const vs = konuSahibi(vasiyet.konu);
        // k/ (yetenek, kanal kısıtlaması) ve n/ (kanal uyarısı) yalnız broker'dan çıkar: vasiyetle de yazılamaz.
        if (/^digicbserver\/((x|oz|e|k|n|t)\/|bot$)/.test(vasiyet.konu) || seviyeSayisi(vasiyet.konu) > ADAY_SEVIYE_MAKS
            || (vs && c.iid && vs.id !== c.iid)) {
          this.log.warn(`CB: izinsiz vasiyet konusu yok sayildi ${kimlik.s} (${c.ip})`);
          vasiyet = null;
        }
      }
    }
    if (c.iid === YONETIM_ODASI) { return this.connack(c, 2, true); }   // Yönetim Kanalı'nın ayrılmış kimliği
    // Bot kimlikleri ayrılmıştır: uygulamalar botu bu kimlikten tanır, başka istemci kullanamaz (tersi de geçerli).
    if (c.iid && BOT_KIMLIK_RE.test(c.iid) !== (c.app === BOT_UYGULAMA)) {
      this.log.warn(`CB: bot kimligi yalniz denetim botunundur ${kimlik.s} (${c.ip})`);
      return this.connack(c, 2, true);
    }
    c.yoneticiHash = yoneticiHash;
    // Engelli kurulum / IP bağlanamaz / blocked install or IP cannot connect
    if ((c.iid && this.web.engel.install.has(c.iid)) || (c.ip && this.web.engel.ip.has(c.ip))) {
      this.log.info(`CB: engelli istemci reddedildi ${kimlik.s}`);
      return this.connack(c, 5, true);
    }
    // Yönetici kesti (Digi CB dışı): bekleme süresince bağlanamaz / kicked: no reconnect for a while
    const kesikBitis = c.iid ? this.web.kesilen.get(c.iid) : undefined;
    if (kesikBitis !== undefined) {
      if (Date.now() < kesikBitis && c.app !== 'dcb') {
        this.log.info(`CB: kesilen istemci reddedildi ${kimlik.s}`);
        return this.connack(c, 5, true);
      }
      if (Date.now() >= kesikBitis) { this.web.kesilen.delete(c.iid); }
    }

    // Eski sürüm (ortak parola, kimliğini kanıtlayamaz) imzalı uygulamayla görülmüş bir kurulumu kullanamaz:
    // bağlı olsun olmasın, o istasyonun adına konuşamaz / onu düşüremez.
    if (c.eski && c.iid && this.imzaliKurulumlar.has(c.iid)) {
      this.log.warn(`CB: eski surum imzali kurulum kimligini kullanamaz ${kimlik.s} (${c.ip})`);
      return this.connack(c, 2, true);
    }
    // Aynı kimlik zaten bağlıysa eskisi düşürülür (vasiyeti yayınlanır) — yalnız yeni bağlantı o kimliğin
    // sahibi olabilecekse:
    //  • Doğrulanmış yöneticinin kimliği yöneticinin kendi anahtarı olmadan devralınamaz.
    //  • İmzalı uygulama (Digi CB / Digi Voice) imzasıyla kimliğini kanıtlar: devralır (ağ değişince yeniden bağlanma).
    //  • Eski sürüm imzalı bağlantıyı hiç devralamaz; eski sürümü yalnız aynı adresten ya da eski bağlantı
    //    bir keepalive süresi sessiz kaldıysa (kopmuş soket) devralır. Reddedilen istemci yeniden dener.
    const eski = this.kimlikler.get(kimlik.s);
    if (eski && eski !== c && (this.yonetici(eski) || this.moderator(eski)) && eski.yoneticiHash !== yoneticiHash) {
      this.log.warn(`CB: yonetici kimligi devralma denemesi reddedildi ${kimlik.s} (${c.ip})`);
      return this.connack(c, 2, true);
    }
    if (eski && eski !== c && !eski.kapali && c.eski) {
      if (!eski.eski) {
        this.log.warn(`CB: eski surum imzali baglantiyi devralamaz ${kimlik.s} (${c.ip})`);
        return this.connack(c, 2, true);
      }
      const sessiz = Date.now() - eski.gorulen;
      const esik = eski.anahtar > 0 ? eski.anahtar * 1000 : ESKI_DEVRALMA_MS;
      if (eski.ip !== c.ip && sessiz < esik) {
        this.log.warn(`CB: kimlik baska adreste etkin, devralma reddedildi ${kimlik.s} (${c.ip})`);
        return this.connack(c, 3, true);
      }
    }
    if (eski && eski !== c) {
      this.log.info(`CB: ayni kimlik yeniden baglandi, eski dusuruluyor / duplicate clientId: ${kimlik.s}`);
      this.kapat(eski, 'ayni-kimlik', true);
    }

    if (!c.eski && c.iid && (c.app === 'dcb' || c.app === 'dv')) {
      if (this.imzaliKurulumlar.size >= IMZALI_KURULUM_MAKS) {
        this.imzaliKurulumlar.delete(this.imzaliKurulumlar.values().next().value);
      }
      this.imzaliKurulumlar.add(c.iid);
    }
    c.baglandi = true;
    c.kimlik = kimlik.s;
    c.anahtar = surVal;
    c.vasiyet = vasiyet;
    this.ipBekleyenBitti(c);
    this.kimlikler.set(kimlik.s, c);
    if (c.elZamanAsimi) { clearTimeout(c.elZamanAsimi); c.elZamanAsimi = null; }
    this.connack(c, 0, false);
    this.log.info(`CB: istemci baglandi ${kimlik.s} (${c.app}, ${c.ip}, aktif ${this.istemciler.size})`);
  }

  connack(c, rc, kapat) {
    this.gonder(c, Buffer.from([0x20, 0x02, 0x00, rc]));
    if (kapat) { this.kapat(c, `connack-${rc}`, false); }
  }

  /* ── PUBLISH ───────────────────────────────────────────────────────── */

  yayinAl(c, bayrak, govde) {
    const qos = (bayrak >> 1) & 0x03;
    const tut = (bayrak & 0x01) !== 0;
    if (qos === 3) { throw new Error('PUBLISH QoS 3'); }
    if (qos === 2) { throw new Error('QoS2 desteklenmez'); }

    const konu = dizgiOku(govde, 0);
    let p = konu.p;
    let pid = 0;
    if (qos > 0) {
      if (p + 2 > govde.length) { throw new Error('PUBLISH paket kimligi eksik'); }
      pid = govde.readUInt16BE(p);
      p += 2;
    }
    const yuk = govde.subarray(p);

    const icKonu = konuGecerli(konu.s) ? this.iceCevir(c, konu.s) : null;
    c.yayinQos = qos;
    c.yayinTut = tut;
    c.yukYerine = null;
    c.yayinTazeleme = false;
    c.seyrekAday = null;
    c.rxKapali = false;
    // Uygulamalar en çok 4 seviyeli konu kullanır. Daha derin konu her yayında tüm istemcilerin aboneliklerini
    // tek tek taratır (tek istemci broker'ı yavaşlatabilir); ses paketi de birkaç yüz bayttır.
    const reddet = icKonu !== null && (seviyeSayisi(icKonu) > ADAY_SEVIYE_MAKS
      || (yuk.length > SES_YUK_MAKS && icKonu.startsWith(`${ONEK}a/`)));
    if (reddet) { c.dusen += 1; this.sayac.hizDusen += 1; }
    if (icKonu !== null && !reddet && this.yonetimIzni(c, icKonu, yuk)) {
      const simdi = Date.now();
      if (simdi - c.yayinPencere >= 1000) {
        c.yayinPencere = simdi;
        c.yayinSayi = 0;
      }
      c.yayinSayi += 1;
      if (c.yayinSayi > YAYIN_LIMITI) {
        c.dusen += 1;
        this.sayac.hizDusen += 1;
      } else if (c.yukYerine) {
        // Susturulan: diğerlerine TX'siz presence, kendisine aslı
        this.tutYazan = c;
        try { this.yay(icKonu, c.yukYerine, qos, tut, c, yuk, c.yayinTazeleme); } finally { this.tutYazan = null; }
        if (c.seyrekAday && !c.yayinTazeleme) { c.sonSeyrek = c.seyrekAday; }
      } else {
        this.yalnizYonetici = c.rxKapali === true;
        this.sesKonum = this.web.kanalEngel.size > 0 && yuk.length > 1 && icKonu.startsWith(`${ONEK}a/`) && ozelOda(icKonu) === null
          ? Number(icKonu.split('/')[2]) * 8 + yuk[1] : -1;
        // Canlı çeviri metni: kanaldan engelli olan sesi duymadığı gibi metnini de almaz.
        if (icKonu.startsWith(`${ONEK}t/`) && this.web.kanalEngel.size > 0) { this.sesKonum = c.metinKonum; }
        this.tutYazan = c;
        try { this.yay(icKonu, yuk, qos, tut, null, null, c.yayinTazeleme); } finally { this.yalnizYonetici = false; this.sesKonum = -1; this.tutYazan = null; }
        if (c.seyrekAday && !c.yayinTazeleme) { c.sonSeyrek = c.seyrekAday; }
      }
    }
    c.yukYerine = null;
    c.yayinTazeleme = false;
    c.seyrekAday = null;
    // Geçersiz/digicbserver dışı konular yok sayılır; QoS1 yine de onaylanır.

    if (qos === 1) {
      const onay = Buffer.alloc(4);
      onay[0] = 0x40;
      onay[1] = 0x02;
      onay.writeUInt16BE(pid, 2);
      this.gonder(c, onay);
    }
  }

  /**
   * Yönetim denetimi: false → yayın iletilmez (QoS1 yine onaylanır).
   *  • Yöneticinin konuları (digicbserver/p/<id>, digicbserver/a/<k>/<id>) başka bağlantıdan yayınlanamaz.
   *  • Presence'taki ad engelli ya da izinsiz korumalı ise istemci düşürülür.
   *  • Mandaldan düşürülen istemcinin sesi, 1,5 sn susana kadar atılır.
   */
  yonetimIzni(c, konu, yuk) {
    // Denetim botu bildirimi: broker tüketir. Botun kendisi yalnız presence yayınlar, hiçbir kanalda konuşamaz.
    if (konu === `${ONEK}bot`) {
      if (c.app !== BOT_UYGULAMA || !this.botBildirim(c, yuk)) { c.dusen += 1; }
      return false;
    }
    if (c.app === BOT_UYGULAMA && konu !== `${ONEK}p/${c.iid}`) { c.dusen += 1; return false; }
    // Yönetici dürtmesi (digicbserver/x/<kurulum>): yalnız doğrulanmış yönetici gönderebilir; broker komutu hemen uygular.
    if (konu.startsWith(`${ONEK}x/`)) {
      const hedef = konu.slice(ONEK.length + 2);
      const yon = this.yonetici(c);
      const mod = yon ? null : this.moderator(c);
      if ((!yon && !mod) || !/^[A-Za-z0-9_-]{8,64}$/.test(hedef)) { c.dusen += 1; return false; }
      if (hedef === c.iid) { return false; }
      const tur = yuk.toString('utf8', 0, Math.min(yuk.length, 4));
      if (mod) {
        // Moderatör: yalnız izinli komut, yalnız normal kullanıcıya (yönetici / moderatör hedef olamaz).
        const izinli = (tur === 'm' && mod.p.has('message')) || (tur === 'u' && mod.p.has('unlatch'))
          || (tur === 'k' && (mod.p.has('kick') || mod.p.has('block')));
        if (!izinli) { c.dusen += 1; return false; }
        for (const h of Array.from(this.istemciler)) {
          if (h.iid !== hedef || !h.baglandi || h.kapali) { continue; }
          if (this.korunanAd(h.ad) || this.yonetici(h) || this.moderator(h)) { continue; }
          if (!this.kapsamda(mod, h.kanal, h.mod)) { continue; }   // kanal moderatörü: hedef kendi kanalında değil
          if (tur === 'm') { this.durt(h, 'm'); } else if (tur === 'u') { this.dusur(h); } else { this.kesDurt(h, 'moderator-kesti'); }
        }
        return false;
      }
      for (const h of Array.from(this.istemciler)) {
        if (h.iid !== hedef || !h.baglandi || h.kapali) { continue; }
        // 'm': kişiye özel mesaj var — yalnız dürtülür (yöneticiye de gönderilebilir).
        if (tur === 'm') { this.durt(h, 'm'); continue; }
        // Yönetici hedef olamaz: yalnız şu an korumalı adı kullanan (anahtarı olup başka adla yayın yapan değil).
        if (h.ad && this.web.korunan.has(adIskeleti(h.ad))) { continue; }
        if (tur === 'u') { this.dusur(h); } else if (tur === 'k') { this.kesDurt(h, 'yonetici-kesti'); }
      }
      return false;   // dürtme broker'da gönderildi; ayrıca iletilmez
    }
    // Yetenek konusu (digicbserver/k/…) yalnız broker'dan istemciye gider.
    if (konu.startsWith(`${ONEK}k/`)) { c.dusen += 1; return false; }
    // Kanal uyarısı (digicbserver/n/<kurulum>) yalnız broker'dan istemciye gider.
    if (konu.startsWith(`${ONEK}n/`)) { c.dusen += 1; return false; }
    // Özel oda denetimi: broker tüketir, hiçbir zaman iletilmez.
    if (konu.startsWith(`${ONEK}oz/`)) {
      this.odaDenetim(c, konu.slice(ONEK.length + 3), yuk);
      return false;
    }
    // Digi CB etkileşimi (digicbserver/e/<hedef>/<gönderen>: selam, kanala çağrı…): yalnız kendi kurulum kimliğiyle,
    // küçük yük, en çok saniyede bir; ses / kanal kilidi kuralları uygulanmaz.
    if (konu.startsWith(`${ONEK}e/`)) {
      const p = konu.split('/');
      const simdi = Date.now();
      if (p.length !== 4 || !c.iid || p[3] !== c.iid || p[2] === c.iid || !/^[A-Za-z0-9_-]{8,64}$/.test(p[2])
          || yuk.length > 512 || simdi - (c.etkilesimSon || 0) < 1000) {
        c.dusen += 1;
        return false;
      }
      c.etkilesimSon = simdi;
      if (this.susturuldu(c)) { this.sayac.susturDusen += 1; return false; }   // susturulan: sessizce atılır
      return true;
    }
    // Canlı çeviri metni (digicbserver/t/<kanal>/<gönderen>)
    if (konu.startsWith(`${ONEK}t/`)) {
      const izin = this.metinIzni(c, konu, yuk);
      if (!izin) { c.dusen += 1; this.sayac.metinDusen = (this.sayac.metinDusen || 0) + 1; }
      return izin;
    }
    // Yol durumu (digicbserver/y/<kurulum>_<yuva>): yalnız kendi kurulumunun yuvalarına.
    if (konu.startsWith(`${ONEK}y/`)) {
      const anahtar = konu.slice(ONEK.length + 2);
      if (c.iid && !anahtar.startsWith(`${c.iid}_`) && !this.sahiplikGecer(c, konu)) { return false; }
      return true;
    }
    const s = konuSahibi(konu);
    if (!s) { return true; }
    if (s.id === YONETIM_ODASI) { c.dusen += 1; return false; }
    if (c.iid && s.id !== c.iid && ozelOda(konu) === null && !this.sahiplikGecer(c, konu)) { return false; }
    // Özel oda: yalnız üye, yalnız kendi konusuna yayınlar.
    const oda = ozelOda(konu);
    if (oda !== null) {
      if (s.id !== c.iid || !this.odaUyesi(c, oda)) { c.dusen += 1; return false; }
    }
    if (s.id !== c.iid && this.yoneticiSahibi(s.id, c)) {
      c.dusen += 1;
      return false;
    }
    // İstemci kimliği "digicbserver-<id>" biçiminde değilse (diğer CB uygulamaları) kurulum kimliği
    // ilk presence konusundan öğrenilir (listeleme, kesme ve engel için).
    if (!c.iid && s.tur === 'p' && /^[A-Za-z0-9_-]{8,64}$/.test(s.id)) { c.iid = s.id; }
    if (s.tur === 'p' || s.tur === 'q') {
      if (yuk.length === 0) { c.tx = false; c.sstv = false; return true; }
      let j = null;
      try { j = JSON.parse(yuk.toString('utf8')); } catch (err) { j = null; }
      if (j && typeof j === 'object') {
        const ad = typeof j.name === 'string' ? j.name.slice(0, 40) : '';
        const neden = this.adYasak(c, ad);
        if (neden) {
          this.log.info(`CB: istemci dusuruldu ${c.kimlik} (${neden}: ${ad})`);
          setImmediate(() => this.kapat(c, neden, true));
          return false;
        }
        if (s.id === c.iid) {
          c.ad = ad;
          c.kanal = Number.isFinite(Number(j.ch)) ? Number(j.ch) : c.kanal;
          c.mod = Number.isInteger(j.md) ? j.md : c.mod;
          c.tx = j.tx === true;
          c.sstv = j.sst === true && j.tx === true;
          const gizli = j.hid === true;
          if (gizli !== (c.gizli === true)) {
            c.gizli = gizli;
            if (this.yonetimUyeler.has(c.iid)) { this.yonetimDurumYay(); }
          }
          c.ustune = j.ovr === true;   // yönetici "Üstüne konuş" (yalnız doğrulanmış yöneticide etkili)
          if (typeof j.brk === 'number' && j.tx !== true) { c.breakZaman = Date.now(); }
          // Susturma: son presence saklanır (durum değişince yeniden yayınlanır); susturulanın TX'i diğerlerine gizlenir
          if (s.tur === 'p') {
            c.sonPresence = { konu, yuk: Buffer.from(yuk), qos: c.yayinQos || 0, tut: c.yayinTut === true };
            // Seyrek presence: son tam dağıtımla aynıysa ve süresi dolmadıysa bu yayın "tazeleme"dir.
            const imza = presenceImzasi(j);
            imza.zaman = Date.now();
            c.seyrekAday = imza;
            c.yayinTazeleme = c.yayinTut === true && presenceAyni(c.sonSeyrek, imza)
              && imza.zaman - c.sonSeyrek.zaman < SEYREK_MS;
          }
          c.txGizliSon = this.txGizli(c);
          if (c.txGizliSon) {
            const g = presenceGizle(yuk);
            if (g !== yuk) { c.yukYerine = g; }
          }
        }
      }
      return true;
    }
    // Ses / audio
    const simdi = Date.now();
    // Susturulan: sesi (SSTV dahil) sessizce atılır, kanal kilidini almaz; istemciye hiçbir şey bildirilmez.
    if (this.susturuldu(c)) {
      c.sonSes = simdi;
      c.dusen += 1;
      this.sayac.susturDusen += 1;
      return false;
    }
    // Kanal engeli (kanal moderatörü): susturma sessizdir; engelde uygulama dürtülür (mandalı bıraksın).
    if (this.web.kanalEngel.size > 0 && oda === null && yuk.length > 1) {
      const engel = this.kanalEngeli(c, Number(konu.split('/')[2]) * 8 + yuk[1]);
      if (engel !== null) {
        if (c.kesik && simdi - c.sonSes > SES_SUSMA_MS && simdi >= (c.totBekleme || 0)) { c.kesik = false; }
        c.sonSes = simdi;
        c.dusen += 1;
        this.sayac.susturDusen += 1;
        if (engel === 'eng' && simdi - (c.kisitDurt || 0) > KISIT_DURT_MS) {
          c.kisitDurt = simdi;
          this.durt(c, 'u');
        }
        return false;
      }
    }
    // Kanal kısıtlaması (web "chlocks"): mod paketin [1]. baytıdır. Özel odaya uygulanmaz.
    if (this.web.kisit.size > 0 && oda === null && yuk.length > 1) {
      const ks = this.kisitBak(Number(konu.split('/')[2]), yuk[1]);
      if (ks !== undefined) {
        const afad = c.app === ANONS_UYGULAMA && (ks & KISIT_AFAD) !== 0 && (ks & KISIT_YOK) === 0;
        if ((ks & KISIT_TX) !== 0 && !afad && ((ks & KISIT_YOK) !== 0 || !this.yonetici(c))) {
          // TX'e kapalı: ses atılır, kilit alınmaz; uygulama dürtülür (mandalı bıraksın).
          c.sonSes = simdi;
          c.dusen += 1;
          this.sayac.kisitDusen += 1;
          if (simdi - (c.kisitDurt || 0) > KISIT_DURT_MS) {
            c.kisitDurt = simdi;
            this.durt(c, 'u');
            this.log.info(`CB: kanal TX'e kapali, ses iletilmedi ${c.kimlik} (kanal ${konu.split('/')[2]}, mod ${yuk[1]})`);
          }
          return false;
        }
        // RX'e kapalı: yalnız yöneticiler duyar (AFAD muafsa herkes).
        if ((ks & KISIT_RX) !== 0 && !afad) { c.rxKapali = true; }
      }
    }
    if (c.kesik) {
      if (simdi - c.sonSes > SES_SUSMA_MS && simdi >= (c.totBekleme || 0)) {
        c.kesik = false;            // istemci sustu: yeni yayın serbest
      } else {
        c.sonSes = simdi;
        c.dusen += 1;
        return false;
      }
    }
    // Yayın süresi sınırı: kesintisiz yayın (aralarında SES_SUSMA_MS'ten kısa boşluk) çok uzarsa kesilir.
    if (this.ayar.totMs > 0 && oda === null && !c.yerel && c.app !== ANONS_UYGULAMA) {
      if (!c.yayinBas || simdi - c.sonSes > SES_SUSMA_MS) {
        c.yayinBas = simdi;
      } else if (simdi - c.yayinBas > this.ayar.totMs && !this.yonetici(c)) {
        c.kesik = true;
        c.totBekleme = simdi + TOT_BEKLEME_MS;
        c.yayinBas = 0;
        c.sonSes = simdi;
        c.dusen += 1;
        this.sayac.totKesilen = (this.sayac.totKesilen || 0) + 1;
        this.log.info(`CB: yayin suresi doldu, ses kesildi ${c.kimlik} (kanal ${konu.split('/')[2]}, ${Math.round(this.ayar.totMs / 1000)} sn)`);
        return false;
      }
    }
    // Kanal kilidi: başka biri konuşurken (alıcılar RX'teyken) bu istemcinin sesi iletilmez.
    const kanal = konu.split('/')[2];
    // SSTV resmi: kilidi ne alır ne ona takılır (bkz. başlık notu).
    if (c.sstv && SSTV_KANALLARI.has(kanal)) {
      c.sonSes = simdi;
      return true;
    }
    // Kilit kanal + mod başınadır: FM'de konuşan yalnız FM'i meşgul eder (başka moddaki istasyonu zaten duymayan,
    // onun yüzünden "meşgul" de görmez). Mod paketin [1]. baytıdır (0 FM … 4 CW); özel odada ve tanınmayan
    // yükte kilit eskisi gibi yalnız kanala (odaya) göredir.
    const kilitAd = oda === null && yuk.length > 1 && yuk[1] <= 4 ? `${kanal}:${yuk[1]}` : kanal;
    const k = this.kanalKilidi.get(kilitAd);
    if (k && k.c !== c && !k.c.kapali && simdi - k.son <= KANAL_SUSMA_MS && c.app === ANONS_UYGULAMA
        && k.c.app !== ANONS_UYGULAMA) {
      // Acil anons: kanal anonsun olur, konuşan mandaldan düşer (deprem uyarısı beklemez).
      this.log.info(`CB: acil anons kanali aldi ${c.kimlik} (kanal ${kanal}, kesilen ${k.c.kimlik})`);
      this.dusur(k.c);
      k.c.kesik = true;
      k.c.sonSes = simdi;
      this.kanalKilidi.set(kilitAd, { c, son: simdi });
    } else if (k && k.c !== c && !k.c.kapali && simdi - k.son <= KANAL_SUSMA_MS) {
      if (c.ustune && this.ustuneYetkili(c, k.c, kanal, yuk.length > 1 ? yuk[1] : null)) {
        // Yönetici / `talkover` izinli moderatör "Üstüne konuş": kanal onun olur, konuşan mandaldan düşer.
        this.log.info(`CB: ${this.yonetici(c) ? 'yonetici' : 'moderator'} ustune konustu ${c.kimlik} (kanal ${kanal}, kesilen ${k.c.kimlik})`);
        const ustMod = this.moderator(c);
        if (ustMod && k.c.iid) {
          this.web.ustuneTeslim.push({ id: k.c.iid, nick: k.c.ad || '', ch: Number(kanal), md: yuk.length > 1 ? yuk[1] : null, mod: ustMod.nick, ts: Math.floor(simdi / 1000) });
          if (this.web.ustuneTeslim.length > TESLIM_MAKS) { this.web.ustuneTeslim.shift(); }
        }
        this.dusur(k.c);
        k.c.kesik = true;
        k.c.sonSes = simdi;
        this.kanalKilidi.set(kilitAd, { c, son: simdi });
      } else if (simdi - c.breakZaman > BREAK_IZIN_MS) {
        c.dusen += 1;
        this.sayac.kilitDusen += 1;
        if (simdi - c.kilitLog > KILIT_LOG_MS) {
          c.kilitLog = simdi;
          this.log.info(`CB: kanal mesgul, ses iletilmedi ${c.kimlik} (kanal ${kilitAd}, konusan ${k.c.kimlik})`);
        }
        return false;
      }
      // Break bipi: geçer, kilidi almaz.
    } else if (k && k.c === c) {
      k.son = simdi;
    } else {
      if (!k && this.kanalKilidi.size >= KANAL_KILIDI_MAKS) {
        for (const [ad, e] of this.kanalKilidi) {
          if (e.c.kapali || simdi - e.son > KANAL_SUSMA_MS) { this.kanalKilidi.delete(ad); }
        }
      }
      if (k || this.kanalKilidi.size < KANAL_KILIDI_MAKS) { this.kanalKilidi.set(kilitAd, { c, son: simdi }); }
    }
    c.sonSes = simdi;
    // Canlı çeviri metni yalnız bu yayının (kanal + mod) arkasından kabul edilir; Break bipi yayın sayılmaz.
    if ((oda === null || oda === YONETIM_ODASI) && yuk.length > 1) {
      const sahip = this.kanalKilidi.get(kilitAd);
      if (sahip && sahip.c === c) {
        const y = c.metinYayin;
        const yer = oda === null ? Number(kanal) : kanal;
        if (!y || y.kanal !== yer || y.mod !== yuk[1] || simdi - y.son > SES_SUSMA_MS) {
          c.metinYayin = { kanal: yer, mod: yuk[1], son: simdi, metin: 0 };
        } else { y.son = simdi; }
      }
    }
    if (oda === null && yuk.length > 1) { this.konusmaKaydet(c, kanal, yuk[1], simdi); }
    return true;
  }

  /**
   * Canlı çeviri metni iletilsin mi? Yük {"v":1,"l":"tr","md":0,"x":"metin"}. Metin sesle aynı kurallara bağlıdır:
   * sesi iletilmeyen (susturulan, kesilen, TX'e kapalı / engelli kanaldaki) istemcinin metni de iletilmez.
   */
  metinIzni(c, konu, yuk) {
    const p = konu.split('/');
    if (p.length !== 4 || !c.iid || p[3] !== c.iid || c.eski || c.kesik || yuk.length > METIN_YUK_MAKS) { return false; }
    // Yönetim Kanalı'nda da geçer (yalnız üyeler alır); diğer özel odalarda geçmez.
    const yonetim = p[2] === `o${YONETIM_ODASI}`;
    if (yonetim ? !this.odaUyesi(c, YONETIM_ODASI) : !/^[1-9][0-9]{0,2}$/.test(p[2])) { return false; }
    const kanal = yonetim ? p[2] : Number(p[2]);
    let j = null;
    try { j = JSON.parse(yuk.toString('utf8')); } catch (err) { return false; }
    if (!j || typeof j !== 'object' || typeof j.x !== 'string' || j.x.trim() === '' || j.x.length > METIN_KARAKTER_MAKS
        || typeof j.l !== 'string' || !/^[a-z]{2,3}$/.test(j.l) || !Number.isInteger(j.md) || j.md < 0 || j.md > 4) { return false; }
    // Az önce bu kanal + modda sesi iletilmiş olmalı; yayın başına bir metin.
    const y = c.metinYayin;
    if (!y || y.kanal !== kanal || y.mod !== j.md || Date.now() - y.son > METIN_SURE_MS || y.metin > 0) { return false; }
    if (yonetim) { y.metin = 1; c.metinKonum = -1; return true; }
    if (this.susturuldu(c)) { this.sayac.susturDusen += 1; return false; }
    if (this.kanalEngeli(c, kanal * 8 + j.md) !== null) { return false; }
    const ks = this.kisitBak(kanal, j.md);
    if (ks !== undefined) {
      if ((ks & KISIT_TX) !== 0 && ((ks & KISIT_YOK) !== 0 || !this.yonetici(c))) { return false; }
      if ((ks & KISIT_RX) !== 0) { c.rxKapali = true; }
    }
    y.metin = 1;
    c.metinKonum = kanal * 8 + j.md;
    return true;
  }

  /**
   * Bir yayını tutar (gerekirse) ve abonelere iletir.
   * qos: yayıncının QoS'u. Giden QoS daima 0'dır (bkz. başlık notu).
   */
  /* ── Abone dizini ──────────────────────────────────────────────────── */

  dizinEkle(c, filtre, qos) {
    let m = this.aboneDizin.get(filtre);
    if (!m) { m = new Map(); this.aboneDizin.set(filtre, m); }
    m.set(c, qos);
  }

  dizinSil(c, filtre) {
    const m = this.aboneDizin.get(filtre);
    if (!m) { return; }
    m.delete(c);
    if (m.size === 0) { this.aboneDizin.delete(filtre); }
  }

  /** Konunun aboneleri: Map(istemci -> QoS). Yalnız eşleşebilecek filtrelere bakılır. */
  alicilar(konu) {
    let adaylar = this.adayOnbellek.get(konu);
    if (adaylar === undefined) {
      adaylar = konuAdaylari(konu);
      if (this.adayOnbellek.size >= ADAY_ONBELLEK_MAKS) { this.adayOnbellek.clear(); }
      this.adayOnbellek.set(konu, adaylar);
    }
    if (adaylar === null) {
      // Çok derin konu (uygulamalar kullanmaz): tek tek eşleştir.
      const hepsi = new Map();
      for (const alici of this.istemciler) {
        for (const [f, v] of alici.abonelikler) { if (eslesir(f, konu)) { hepsi.set(alici, v); break; } }
      }
      return hepsi;
    }
    let tek = null;
    let birlesik = null;
    for (const f of adaylar) {
      const m = this.aboneDizin.get(f);
      if (!m) { continue; }
      if (tek === null) { tek = m; continue; }
      if (birlesik === null) { birlesik = new Map(tek); }
      for (const [c, q] of m) { if (!birlesik.has(c)) { birlesik.set(c, q); } }
    }
    return birlesik || tek || BOS_ALICI;
  }

  /** Adres sayacı: MQTT CONNECT tamamlandı (bekleyen değil artık). */
  ipBekleyenBitti(c) {
    if (!c.ipBekliyor) { return; }
    c.ipBekliyor = false;
    const sy = this.ipSayac.get(c.ip);
    if (sy && sy.bekleyen > 0) { sy.bekleyen -= 1; }
  }

  yay(konu, yuk, qos, tut, sahip = null, sahipYuk = null, tazeleme = false) {
    this.sayac.yayin += 1;
    // Yönetici dürtmesi ve oda denetimi yalnız broker'ın kendisinden, doğrudan hedefe gider; asla dağıtılmaz.
    if (konu.startsWith(`${ONEK}x/`) || konu.startsWith(`${ONEK}oz/`)) { return; }
    // Etkileşim (digicbserver/e/<hedef>/<gönderen>) yalnız hedef kuruluma gider.
    const ozelHedef = konu.startsWith(`${ONEK}e/`) ? (konu.split('/')[2] || '') : null;
    // Yalnız presence ve yol durumu, yalnız küçük yük tutulur; diğerleri tutulmadan dağıtılır.
    if (tut && yuk.length > 0 && (yuk.length > TUTMA_YUK_MAKS || !TUTMA_KONU_RE.test(konu))) { tut = false; }

    if (tut) {
      if (yuk.length === 0) {
        this.tutulanSil(konu);
      } else {
        const eski = this.tutulan.get(konu);
        const yazan = this.tutYazan;
        if (eski) {
          // Var olan konu güncellenir; kota sahibi değişmez.
          this.tutulan.set(konu, { yuk: Buffer.from(yuk), qos, ts: Date.now(), ip: eski.ip });
        } else if (this.tutKotaVar(yazan, konu)) {
          if (this.tutulan.size >= TUTMA_MAKS) { this.tutulanSuprur(true); }
          if (this.tutulan.size < TUTMA_MAKS) {
            const ip = yazan && !yazan.yerel ? yazan.ip : null;
            this.tutulan.set(konu, { yuk: Buffer.from(yuk), qos, ts: Date.now(), ip });
            if (ip) { this.tutIp.set(ip, (this.tutIp.get(ip) || 0) + 1); }
            if (yazan) { yazan.tutKonular.add(konu); }
          }
        } else {
          tut = false;   // kota doldu: mesaj yine dağıtılır, yalnız saklanmaz
        }
      }
    }

    // Boş yük tutulan mesajı siler; kendisi abonelere yine de "boş" olarak gider.
    const paket = mqttPaket(0x30, Buffer.concat([mqttDizgi(konu), yuk]));
    if (paket.length > MAX_MQTT_PAKET + 8) { return; }
    const kare = wsKare(0x2, paket);
    let eskiKare = null;   // geçiş: eski sürüme eski önekli kopya (gerekince bir kez kurulur)
    const oda = ozelOda(konu);
    // Denetim botu: muaf kişinin sesi / metni ona iletilmez.
    const botaKapali = this.tutYazan !== null && this.tutYazan !== undefined && /^digicbserver\/[at]\//.test(konu)
      && this.botMuaf(this.tutYazan);

    for (const alici of this.alicilar(konu).keys()) {
      if (!alici.baglandi || alici.kapali) { continue; }
      if (ozelHedef !== null && alici.iid !== ozelHedef) { continue; }
      if (botaKapali && alici.app === BOT_UYGULAMA) { continue; }
      if (tazeleme && alici.seyrek && alici !== sahip) { this.sayac.seyrekAtlanan += 1; continue; }
      if (oda !== null && !this.odaUyesi(alici, oda)) { continue; }
      if (this.yalnizYonetici && !this.yonetici(alici)) { continue; }
      if (this.sesKonum >= 0 && this.kanalEngeli(alici, this.sesKonum) === 'eng') { continue; }   // bu kanaldan engelli: duymaz
      // Susturulan yayıncının kendisi: aslını alır (sahipYuk) ya da yeniden yayında hiç almaz (zaten aslı onda)
      if (sahip !== null && alici === sahip) {
        if (sahipYuk === null) { continue; }
        const k = alici.eski ? this.disaCevir(alici, konu) : konu;
        this.gonderSoket(alici, wsKare(0x2, mqttPaket(0x30, Buffer.concat([mqttDizgi(k), sahipYuk]))));
        continue;
      }
      // Giden QoS = min(yayın, abonelik), ama 1 → 0 indirgenir.
      if (konu.startsWith(`${ONEK}a/`) && alici.soket.writableLength > TIKANMA_ESIGI) {
        alici.dusen += 1;
        this.sayac.tikanmaDusen += 1;
        continue;
      }
      if (alici.eski) {
        if (!eskiKare) { eskiKare = wsKare(0x2, mqttPaket(0x30, Buffer.concat([mqttDizgi(this.disaCevir(alici, konu)), yuk]))); }
        this.gonderSoket(alici, eskiKare);
      } else {
        this.gonderSoket(alici, kare);
      }
    }
  }

  /* ── SUBSCRIBE / UNSUBSCRIBE ───────────────────────────────────────── */

  abonele(c, bayrak, govde) {
    if (bayrak !== 0x02) { throw new Error('SUBSCRIBE bayragi hatali'); }
    if (govde.length < 2) { throw new Error('SUBSCRIBE kisa'); }
    const pid = govde.readUInt16BE(0);
    let p = 2;
    const kodlar = [];
    const verilenler = [];
    let seyrekIstendi = false;
    let kisitIstendi = false;

    while (p < govde.length) {
      const f = dizgiOku(govde, p);
      p = f.p;
      if (p >= govde.length) { throw new Error('SUBSCRIBE QoS eksik'); }
      const istenen = govde[p] & 0x03;
      p += 1;
      if (istenen === 3) { throw new Error('SUBSCRIBE QoS 3'); }

      const icFiltre = filtreGecerli(f.s) ? this.iceFiltre(c, f.s) : null;
      if (icFiltre === null) {
        kodlar.push(0x80);
        continue;
      }
      if (!c.abonelikler.has(icFiltre) && c.abonelikler.size >= MAX_ABONELIK) {
        kodlar.push(0x80);
        continue;
      }
      const verilen = Math.min(istenen, 1);
      c.abonelikler.set(icFiltre, verilen);
      this.dizinEkle(c, icFiltre, verilen);
      if (icFiltre === SEYREK_FILTRE) { seyrekIstendi = true; }
      if (icFiltre === KISIT_FILTRE) { kisitIstendi = true; }
      kodlar.push(verilen);
      verilenler.push(icFiltre);
    }

    if (kodlar.length === 0) { throw new Error('SUBSCRIBE bos'); }

    const ack = Buffer.concat([Buffer.from([0x90]), kalanUzunluk(2 + kodlar.length),
      Buffer.from([pid >> 8, pid & 0xff]), Buffer.from(kodlar)]);
    this.gonder(c, ack);

    // Seyrek presence yeteneği: broker onaylar (istemci ancak bu onayı alınca uzun zaman aşımına geçer).
    if (seyrekIstendi) {
      c.seyrek = true;
      const onay = Buffer.from(JSON.stringify({ ttl: SEYREK_TTL_S }), 'utf8');
      this.gonderSoket(c, wsKare(0x2, mqttPaket(0x30, Buffer.concat([mqttDizgi(this.disaCevir(c, SEYREK_FILTRE)), onay]))));
    }

    // Kanal kısıtlaması yeteneği: güncel liste hemen gider (boş olsa da), sonra her değişiklikte.
    if (kisitIstendi) { this.kisitGonder(c); }

    // SUBACK'ten sonra eşleşen tutulan mesajları gönder.
    for (const f of verilenler) { this.tutulanlariGonder(c, f); }
  }

  tutulanlariGonder(c, filtre) {
    // Süresi dolanlar 1 sn'de bir supur() ile atılır; burada her abonelikte tüm tabloyu taramayız.
    const joker = filtre.search(/[+#]/);
    let aday;
    if (joker < 0) {
      // Jokersiz filtre: tek kayıt
      const k = this.tutulan.get(filtre);
      aday = k ? [[filtre, k]] : [];
    } else {
      aday = this.tutulan;
    }
    const onek = joker < 0 ? filtre : filtre.slice(0, joker);
    const simdi = Date.now();
    // Jokerli abonelik tüm tutulan mesajları yeniden gönderir; abonelikte hız sınırı olmadığından tek istemci
    // küçük paketlerle çok büyük gönderim tetikleyebilirdi. İstemci başına pencere bütçesi uygulanır.
    if (joker >= 0 && simdi - (c.tutPencere || 0) >= TUT_GONDERIM_PENCERE_MS) { c.tutPencere = simdi; c.tutBayt = 0; }
    for (const [konu, kayit] of aday) {
      if (c.kapali) { return; }
      if (!konu.startsWith(onek) || simdi - kayit.ts > TUTMA_TTL_MS) { continue; }
      if (!eslesir(filtre, konu)) { continue; }
      const oda = ozelOda(konu);
      if (oda !== null && !this.odaUyesi(c, oda)) { continue; }
      if (joker >= 0) {
        if ((c.tutBayt || 0) + kayit.yuk.length > TUT_GONDERIM_MAKS) {
          if (!c.tutUyari) {
            c.tutUyari = true;
            this.log.warn(`CB: tutulan mesaj gonderim siniri asildi ${c.kimlik || c.id} (${c.ip})`);
          }
          return;
        }
        c.tutBayt = (c.tutBayt || 0) + kayit.yuk.length;
      }
      const paket = mqttPaket(0x31, Buffer.concat([mqttDizgi(this.disaCevir(c, konu)), kayit.yuk]));
      this.gonderSoket(c, wsKare(0x2, paket));
    }
  }

  aboneligiBitir(c, bayrak, govde) {
    if (bayrak !== 0x02) { throw new Error('UNSUBSCRIBE bayragi hatali'); }
    if (govde.length < 2) { throw new Error('UNSUBSCRIBE kisa'); }
    const pid = govde.readUInt16BE(0);
    let p = 2;
    while (p < govde.length) {
      const f = dizgiOku(govde, p);
      p = f.p;
      const ic = this.iceFiltre(c, f.s) || f.s;
      c.abonelikler.delete(ic);
      this.dizinSil(c, ic);
      if (ic === SEYREK_FILTRE) { c.seyrek = false; }
    }
    this.gonder(c, Buffer.from([0xb0, 0x02, pid >> 8, pid & 0xff]));
  }

  /* ── Tutulan mesajlar: süre sonu ───────────────────────────────────── */

  /** Tutulan kaydı siler ve adres kotasını geri verir. */
  tutulanSil(konu) {
    const kayit = this.tutulan.get(konu);
    if (!kayit) { return; }
    this.tutulan.delete(konu);
    if (kayit.ip) {
      const n = (this.tutIp.get(kayit.ip) || 0) - 1;
      if (n > 0) { this.tutIp.set(kayit.ip, n); } else { this.tutIp.delete(kayit.ip); }
    }
  }

  /** Bu istemci yeni bir konuya saklı mesaj yazabilir mi? (broker'ın kendi yayınları ve yerel bağlantılar sınırsız) */
  tutKotaVar(c, konu) {
    if (!c || c.yerel) { return true; }
    if (c.tutKonular.size >= TUT_ISTEMCI_MAKS) {
      for (const k of c.tutKonular) { if (!this.tutulan.has(k)) { c.tutKonular.delete(k); } }
    }
    const ipSayi = this.tutIp.get(c.ip) || 0;
    if (c.tutKonular.size < TUT_ISTEMCI_MAKS && ipSayi < this.ayar.maxPerIp * TUT_IP_CARPAN) { return true; }
    c.dusen += 1;
    this.sayac.hizDusen += 1;
    if (!c.tutUyari) {
      c.tutUyari = true;
      this.log.warn(`CB: tutulan mesaj kotasi doldu ${c.kimlik || c.id} (${c.ip}, istemci ${c.tutKonular.size}, adres ${ipSayi})`);
    }
    return false;
  }

  /** Süresi dolanları siler. zorla=true iken kapasite için bir miktar da yer açar. */
  tutulanSuprur(zorla) {
    const simdi = Date.now();
    for (const [konu, kayit] of this.tutulan) {
      if (simdi - kayit.ts > TUTMA_TTL_MS) { this.tutulanSil(konu); }
    }
    if (zorla && this.tutulan.size >= TUTMA_MAKS) {
      // Kapasite dolduysa en eski kayıtlardan birkaçını at (nadir durum).
      let sayi = 0;
      for (const konu of [...this.tutulan.keys()].slice(0, 100)) {
        this.tutulanSil(konu);
        sayi += 1;
        if (sayi >= 100) { break; }
      }
    }
  }

  /* ── Gönderme, kapatma, süpürme ────────────────────────────────────── */

  gonder(c, paket) {
    this.gonderSoket(c, wsKare(0x2, paket));
  }

  /**
   * Bir istemciyi kapatır. vasiyetYayinla=false ise vasiyet (will) yayınlanmaz
   * (temiz DISCONNECT ya da kimlik sızıntısı yok). `kapanisKodu` varsa WebSocket
   * kapatma çerçevesi gönderilir.
   */
  kapat(c, neden, vasiyetYayinla, kapanisKodu) {
    if (c.kapali) { return; }
    c.kapali = true;
    if (c.elZamanAsimi) { clearTimeout(c.elZamanAsimi); c.elZamanAsimi = null; }
    this.istemciler.delete(c);
    for (const f of c.abonelikler.keys()) { this.dizinSil(c, f); }
    this.ipBekleyenBitti(c);
    if (c.ipSayildi) {
      c.ipSayildi = false;
      const sy = this.ipSayac.get(c.ip);
      if (sy) { sy.toplam -= 1; if (sy.toplam <= 0) { this.ipSayac.delete(c.ip); } }
    }
    if (c.kimlik && this.kimlikler.get(c.kimlik) === c) { this.kimlikler.delete(c.kimlik); }
    this.odaAyrildi(c);

    if (vasiyetYayinla && c.vasiyet) {
      const v = c.vasiyet;
      c.vasiyet = null;
      try {
        if (v.tut) {
          this.tutYazan = c;
          try { this.yay(v.konu, v.yuk, v.qos, true); } finally { this.tutYazan = null; }
        } else {
          this.yay(v.konu, v.yuk, v.qos, false);
        }
      } catch (err) {
        this.log.warn(`CB: vasiyet yayini basarisiz / will publish failed: ${err.message}`);
      }
    }
    // Ayrılış garantisi: istemcinin tutulan presence'ı hâlâ duruyorsa (vasiyeti yoksa / silmediyse) broker siler.
    // Seyrek presence alan istemciler ayrılışı tazeleme kesilmesinden değil bu boş kayıttan öğrenir.
    if (c.baglandi && c.sonPresence && neden !== 'ayni-kimlik' && this.tutulan.has(c.sonPresence.konu)) {
      try { this.yay(c.sonPresence.konu, Buffer.alloc(0), 1, true); } catch (err) { /* yok */ }
    }
    c.sonPresence = null;

    if (c.baglandi) {
      this.log.info(`CB: istemci ayrildi ${c.kimlik || c.id} (${neden}, dusen ${c.dusen})`);
    } else {
      this.log.debug(`CB: baglanmadan kapandi #${c.id} (${neden})`);
    }

    try {
      if (kapanisKodu) {
        c.soket.end(wsKare(0x8, kapanisKodu), () => { /* yazıldı */ });
      } else {
        c.soket.end();
      }
    } catch (err) { /* yok */ }
    const yikici = setTimeout(() => { try { c.soket.destroy(); } catch (e) { /* yok */ } }, 1000);
    if (yikici.unref) { yikici.unref(); }
  }

  /** 1 sn'de bir: keepalive aşımı, bağlanmamış istemciler, süresi dolan tutulanlar. */
  supur() {
    const simdi = Date.now();
    const eskiIzin = this.eskiIzinli();
    for (const c of Array.from(this.istemciler)) {
      if (c.kapali) { continue; }
      if (c.baglandi && c.eski && !eskiIzin) {
        this.kapat(c, 'eski-surum-gecis-bitti', true);
      } else if (c.baglandi && simdi - c.gorulen > (c.anahtar > 0 ? c.anahtar : ANAHTARSIZ_SURE_S) * 1500) {
        this.kapat(c, 'keepalive-zaman-asimi', true);
      } else if (!c.baglandi && simdi - c.kurulan > CONNECT_MS) {
        this.kapat(c, 'connect-zaman-asimi', false);
      }
    }
    this.tutulanSuprur(false);
    this.uyariSupur(simdi);
  }

  durum() {
    return {
      istemci: this.istemciler.size,
      tutulan: this.tutulan.size,
      yayin: this.sayac.yayin,
      hizDusen: this.sayac.hizDusen,
      tikanmaDusen: this.sayac.tikanmaDusen,
    };
  }
}

/* ══ Demultiplexer ═══════════════════════════════════════════════════════════ */

/**
 * Soketten ilk ≥4 baytı (ya da SNIFF_MS zaman aşımını) bekler.
 * onBitti(durum, tampon): durum 'ok' | 'zaman-asimi' | 'kapandi'.
 */
function sniff(soket, onBitti) {
  let tampon = Buffer.alloc(0);
  let bitti = false;
  let zamanlayici = null;

  const bitir = (durum) => {
    if (bitti) { return; }
    bitti = true;
    clearTimeout(zamanlayici);
    soket.removeListener('readable', okunabilir);
    soket.removeListener('error', hata);
    soket.removeListener('close', kapandi);
    soket.removeListener('end', kapandi);
    onBitti(durum, tampon);
  };
  const okunabilir = () => {
    for (;;) {
      const parca = soket.read();
      if (parca === null) { break; }
      tampon = Buffer.concat([tampon, parca]);
      if (tampon.length >= 4) { bitir('ok'); return; }
    }
  };
  const hata = () => bitir('kapandi');
  const kapandi = () => bitir('kapandi');

  zamanlayici = setTimeout(() => bitir('zaman-asimi'), SNIFF_MS);
  soket.on('readable', okunabilir);
  soket.on('error', hata);
  soket.on('close', kapandi);
  soket.on('end', kapandi);
  okunabilir();
}

/**
 * Orijinal 'connection' dinleyicilerini AYNEN çağırır. Okunan bayt geri konur.
 */
function dvpxeVer(srv, dinleyiciler, soket, tampon) {
  if (tampon && tampon.length) { soket.unshift(tampon); }
  for (const fn of dinleyiciler) { fn.call(srv, soket); }
  // Sniff 'readable' dinleyicisini kullandığı için akış "akmıyor" durumunda kalmış
  // olabilir; DVPX 'data' dinleyicisi ekledi ise akışı başlat.
  if (soket.listenerCount('data') > 0 && soket.readableFlowing !== true) {
    soket.resume();
  }
}

/** TCP sunucusunun 'connection' dinleyicilerini değiştirir. */
function demuxKur(srv, araci, ayar, log) {
  const dinleyiciler = srv.rawListeners('connection');
  srv.removeAllListeners('connection');

  const tlsYolu = (soket, ilk) => {
    if (!ayar.tlsCtx) {
      log.debug('CB: TLS istendi ama sertifika yok; baglanti kapatiliyor');
      soket.destroy();
      return;
    }
    soket.unshift(ilk);
    soket.on('error', () => { try { soket.destroy(); } catch (e) { /* yok */ } });
    const ts = new tls.TLSSocket(soket, { isServer: true, secureContext: ayar.tlsCtx });
    ts.on('error', () => { try { ts.destroy(); } catch (e) { /* yok */ } });
    sniff(ts, (durum, t2) => {
      if (durum === 'kapandi') { try { ts.destroy(); } catch (e) { /* yok */ } return; }
      if (t2.length >= 4 && t2.toString('latin1', 0, 4) === 'GET ') {
        araci.kabulEt(ts, t2);
      } else {
        dvpxeVer(srv, dinleyiciler, ts, t2);
      }
    });
  };

  srv.on('connection', (soket) => {
    try {
      sniff(soket, (durum, tampon) => {
        if (durum === 'kapandi') { try { soket.destroy(); } catch (e) { /* yok */ } return; }
        if (tampon.length > 0 && tampon[0] === 0x16) {
          tlsYolu(soket, tampon);
          return;
        }
        if (tampon.length >= 4 && tampon.toString('latin1', 0, 4) === 'GET ') {
          araci.kabulEt(soket, tampon);
          return;
        }
        dvpxeVer(srv, dinleyiciler, soket, tampon);
      });
    } catch (err) {
      log.warn(`CB: demux hatasi / demux error: ${err.message}`);
      try { soket.destroy(); } catch (e) { /* yok */ }
    }
  });
}

/**
 * CB aracısını başlatır. TCP sunucusunu (tcp nesnesinin ilk seviye
 * özelliklerinden biri net.Server) bulur ve bağlantı demultiplexer'ını kurar.
 *
 * @param {{tcp: object, cfg: object, log: object}} o
 * @returns {CbAraci|null} sunucu bulunamazsa ya da cb.enabled=false ise null
 */
function cbBaslat({ tcp, cfg, log: ham }) {
  const log = guvenliLog(ham);

  const ayar = okuAyar(cfg, log);
  if (!ayar.enabled) {
    log.info('CB aracisi kapali (cb.enabled=false)');
    return null;
  }

  const srv = netSunucuBul(tcp);
  if (!srv) {
    log.warn('CB aracisi: TCP sunucusu bulunamadi; CB devre disi / TCP server not found');
    return null;
  }

  const araci = new CbAraci(ayar, log);
  demuxKur(srv, araci, ayar, log);
  araci.basla();
  if (ayar.tlsDosya) {
    const t = setInterval(() => { try { tlsYenile(ayar, log); } catch (err) { /* yok */ } }, TLS_YENILE_MS);
    if (t.unref) { t.unref(); }
    araci.tlsYenile = () => tlsYenile(ayar, log);
  }

  const anahtarlar = Object.keys(ayar.appKeys);
  if (anahtarlar.length < UYGULAMALAR.length) {
    log.warn(`CB: uygulama anahtari eksik (cb.appKeys: ${anahtarlar.join(',') || 'yok'}) — yeni surumler baglanamaz`);
  }
  const gecis = !ayar.legacy ? 'kapali' : (ayar.legacyUntil === null ? 'acik (sure yok)' : `acik, bitis ${new Date(ayar.legacyUntil).toISOString()}`);
  log.info(`CB: uygulama kimligi ${anahtarlar.join(',') || 'yok'}; eski surum gecisi ${gecis}`);
  if (ayar.legacy && ayar.legacyUntil === null) {
    log.warn('CB: eski surum gecisi suresiz acik (cb.legacy=true): ortak parola kimligi kanitlamaz, cb.legacyUntil onerilir');
  }
  log.info(`CB aracisi hazir: ayni port (TCP), kullanici "${ayar.user}", `
    + `en fazla ${ayar.maxClients} istemci, TLS ${ayar.tlsCtx ? 'acik' : 'kapali'}`);
  return araci;
}

module.exports = { cbBaslat, _sinama: { eslesir, konuAdaylari } };
