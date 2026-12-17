# -*- coding: utf-8 -*-
"""
YeşilEkran-yFinance veri köprüsü (veri çekme kaynağı: yfinance)
=================================================
Uygulamanın veri köprüsüdür. Veri çekme kaynağı: yfinance (https://github.com/ranaroussi/yfinance);
kullandığı genel (anahtarsız) uç noktalardır; Wickline'ın Node.js katmanının Python karşılığıdır ve
`yesilekran_server.py` ile `alarm_watcher.py`'nin beklediği arayüzü korur:

    BRIDGE.bars / bars_span / symbols / quotes / quote_subscribe / subscribe / search / market ...

Kaynaklar ve sembol biçimleri:
    BIST (Yahoo)        THYAO  XU100  USDTRY  XAUUSD          -> THYAO.IS, XU100.IS, USDTRY=X, GC=F
    Yahoo (dünya)       YAHOO:AAPL  YAHOO:^GSPC  YAHOO:EURUSD=X  (ön eksiz AAPL / ^GSPC de çalışır)
    Binance spot        BINANCE:BTCUSDT          Binance vadeli   BINANCEF:BTCUSDT
    Coinbase            COINBASE:BTC-USD
    Bybit spot/vadeli   BYBIT:BTCUSDT / BYBITF:BTCUSDT
    OKX spot/vadeli     OKX:BTC-USDT / OKXF:BTC-USDT

Yalnızca standart kütüphane kullanılır (ek paket gerekmez; Windows ve Android'de aynı kod çalışır).

Önemli sınırlar:
  * Yahoo'dan Borsa İstanbul verisi ~15 dk GECİKMELİDİR. Kripto borsa verisi gerçek zamanlıdır.
  * Yahoo gün içi geçmiş derinliği: 1dk ≈ 29 gün, 5/15/30dk ≈ 58 gün, 1sa ≈ 2 yıl; günlük ve üstü tüm geçmiş.
    Kripto borsalarında geçmiş borsanın verdiği kadar geriye (sayfa sayfa) yüklenir.
  * 09:55 açılış eşleşme mumu yoktur (Yahoo bu seansı ayrı mum olarak vermez).
  * Canlı akış, kısa aralıklarla (varsayılan 4 sn) yoklama ile sağlanır (WebSocket kullanılmaz).

Zaman damgaları (arayüzle sözleşme): gün içi mumlar gerçek UTC ms (mum başlangıcı);
günlük ve üstü mumlar yerel takvim gününün UTC gece yarısı (1 hafta = pazartesi, 1 ay = ayın 1'i).
"""
import bisect
import gzip
import http.client
import datetime as _dt
import json
import os
import queue
import re
import sys
import threading
import time
import urllib.parse
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor


def app_dir():
    """Kalıcı uygulama klasörü: exe olarak çalışırken exe'nin yanı, aksi halde bu dosyanın klasörü."""
    if os.environ.get("YESILEKRAN_HOME"):           # Android: uygulamanın özel klasörü
        return os.environ["YESILEKRAN_HOME"]
    if getattr(sys, "frozen", False):
        return os.path.dirname(os.path.abspath(sys.executable))
    return os.path.dirname(os.path.abspath(__file__))


def resource_dir():
    """Pakete gömülü dosyalar (sembol listesi): PyInstaller'da _MEIPASS, aksi halde bu dosyanın klasörü."""
    if getattr(sys, "frozen", False) and hasattr(sys, "_MEIPASS"):
        return sys._MEIPASS
    return os.path.dirname(os.path.abspath(__file__))


DAY = 86400
DAY_MS = DAY * 1000
EPOCH = _dt.date(1970, 1, 1)
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0 Safari/537.36"
YAHOO_HOSTS = ("query1.finance.yahoo.com", "query2.finance.yahoo.com")

# YeşilEkran-yFinance zaman dilimi -> (Yahoo tabanı, taban mum sayısı/mum)
TF_BASE = {
    "1m": ("1m", 1), "3m": ("1m", 3), "5m": ("5m", 1), "15m": ("15m", 1), "30m": ("30m", 1),
    "1h": ("60m", 1), "2h": ("60m", 2), "4h": ("60m", 4),
    "1d": ("1d", 1), "1w": ("1wk", 1), "1M": ("1mo", 1), "3M": ("3mo", 1),
}
BASE_SEC = {"1m": 60, "5m": 300, "15m": 900, "30m": 1800, "60m": 3600}
DAILY_BASES = ("1d", "1wk", "1mo", "3mo")
# Yahoo'nun tek istekte verdiği en geniş aralık ve toplam geçmiş derinliği (gün)
SPAN_DAYS = {"1m": 7, "5m": 58, "15m": 58, "30m": 58, "60m": 725}
MAX_DAYS = {"1m": 29, "5m": 58, "15m": 58, "30m": 58, "60m": 725}
TAIL_RANGE = {"1m": "1d", "5m": "1d", "15m": "1d", "30m": "1d", "60m": "5d", "1d": "5d", "1wk": "1mo", "1mo": "3mo", "3mo": "6mo"}

MAX_WATCH = 700          # aynı anda abone olunabilecek en çok izleme listesi sembolü
WATCH_TTL = 40           # izleme listesi sembolü bu kadar sn istenmezse aboneliği düşer
RECENT_KEEP = 8
CHART_POLL = 4.0         # açık grafiklerin yoklama aralığı (sn)
QUOTE_POLL = 6.0         # izleme listesi kotasyon yoklama aralığı (sn)
STALE_SEC = 25 * 60      # son işlem bundan eskiyse kotasyon 'eod' (piyasa kapalı) sayılır (Yahoo ~15 dk gecikmeli)
SERIES_KEEP = 80         # bellekte tutulan (sembol, taban) serisi sayısı

# Yahoo'da karşılığı olan döviz para birimleri (BIST'in 400+ egzotik paritesinden yalnızca bunlar listelenir)
CCY = set("USD EUR GBP JPY CHF AUD CAD NZD TRY CNY CNH SEK NOK DKK PLN CZK HUF RUB SAR AED KWD QAR SGD HKD INR ZAR BRL MXN KRW ILS RON BGN".split())
FX_SPECIAL = {            # emtia / maden: Yahoo vadeli kodları
    "XAUUSD": "GC=F", "XAGUSD": "SI=F", "XPTUSD": "PL=F", "XPDUSD": "PA=F",
    "BRENT": "BZ=F", "WTIUSD": "CL=F",
}
INDEX_RE = re.compile(r"^X[A-Z0-9]{3,5}$")

# Kripto borsaları (Wickline: crypto-exchanges.js / datafeed.js)
EXCH = {"BINANCE": "Binance", "BINANCEF": "Binance Vadeli", "COINBASE": "Coinbase",
        "BYBIT": "Bybit", "BYBITF": "Bybit Vadeli", "OKX": "OKX", "OKXF": "OKX Vadeli"}
BINANCE_REST = {"BINANCE": ("https://data-api.binance.vision", "https://api.binance.com"), "BINANCEF": ("https://fapi.binance.com",)}
BYBIT_REST = ("https://api.bybit.com", "https://api.bytick.com")
OKX_REST = ("https://www.okx.com", "https://aws.okx.com")
COINBASE_REST = "https://api.exchange.coinbase.com"
# YeşilEkran-yFinance zaman dilimi -> borsanın kendi aralık adı (3M her yerde aylıktan türetilir)
CRYPTO_NATIVE = {
    "BINANCE": {"1m": "1m", "3m": "3m", "5m": "5m", "15m": "15m", "30m": "30m", "1h": "1h", "2h": "2h", "4h": "4h", "1d": "1d", "1w": "1w", "1M": "1M"},
    "BYBIT": {"1m": "1", "3m": "3", "5m": "5", "15m": "15", "30m": "30", "1h": "60", "2h": "120", "4h": "240", "1d": "D", "1w": "W", "1M": "M"},
    "OKX": {"1m": "1m", "3m": "3m", "5m": "5m", "15m": "15m", "30m": "30m", "1h": "1H", "2h": "2H", "4h": "4H", "1d": "1Dutc", "1w": "1Wutc", "1M": "1Mutc"},
}
CRYPTO_NATIVE["BINANCEF"] = CRYPTO_NATIVE["BINANCE"]
CRYPTO_NATIVE["BYBITF"] = CRYPTO_NATIVE["BYBIT"]
CRYPTO_NATIVE["OKXF"] = CRYPTO_NATIVE["OKX"]
NATIVE_SEC = {"1m": 60, "3m": 180, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "2h": 7200, "4h": 14400,
              "1": 60, "3": 180, "5": 300, "15": 900, "30": 1800, "60": 3600, "120": 7200, "240": 14400,
              "1H": 3600, "2H": 7200, "4H": 14400, "60s": 60, "300s": 300, "900s": 900, "3600s": 3600, "86400s": 86400}
CB_GRAN = {"60": 60, "300": 300, "900": 900, "3600": 3600, "86400": 86400}
QUOTE_SUFFIX = ("FDUSD", "USDT", "USDC", "BUSD", "TUSD", "USDP", "DAI", "TRY", "EUR", "GBP", "BRL", "BTC", "ETH", "BNB", "USD")
LIST_TTL = 600           # piyasa listeleri önbellek süresi (sn)
# Listede gösterilen endeksler (Yahoo'da XXXXX.IS olarak bulunanlar). Elle yazılan başka XU/X kodları da denenir.
YAHOO_INDICES = set("XU100 XU050 XU030 XUTUM XBANK XUSIN XUMAL XUHIZ XUTEK XHOLD XILTM XINSA XKMYA XMANA XMESY XSGRT "
                    "XTRZM XULAS XGIDA XELKT XTEKS XGMYO XTAST XTCRT XSPOR XYORT XUSRD XBLSM XMADN XKURY".split())


class _ConnPool(object):
    """Host başına açık bağlantı havuzu: her istekte yeni TLS el sıkışması yapmaz (urllib'in aksine)."""
    def __init__(self):
        self.lock = threading.Lock()
        self.idle = {}

    def take(self, scheme, host, timeout, fresh):
        conn = None
        if not fresh:
            with self.lock:
                lst = self.idle.get((scheme, host))
                if lst:
                    conn = lst.pop()
        if conn is not None and conn.sock is not None:
            try:
                conn.sock.settimeout(timeout)
            except OSError:                              # havuzdaki bağlantı kopmuş: yenisini aç
                conn.close()
                conn = None
        if conn is None:
            cls = http.client.HTTPSConnection if scheme == "https" else http.client.HTTPConnection
            conn = cls(host, timeout=timeout)
        return conn

    def give(self, scheme, host, conn):
        with self.lock:
            lst = self.idle.setdefault((scheme, host), [])
            if len(lst) < 8:
                lst.append(conn)
                return
        conn.close()


_POOL = _ConnPool()


def http_get(url, headers, timeout=12):
    """GET -> (durum kodu, gövde baytları). Bağlantıyı yeniden kullanır, gzip ister; kopmuş bağlantıda bir kez yeniden dener."""
    u = urllib.parse.urlsplit(url)
    path = u.path + ("?" + u.query if u.query else "")
    hdrs = dict(headers)
    hdrs["Accept-Encoding"] = "gzip"
    for attempt in (0, 1):
        conn = _POOL.take(u.scheme, u.netloc, timeout, fresh=bool(attempt))
        try:
            conn.request("GET", path, headers=hdrs)
            r = conn.getresponse()
            body = r.read()
            if (r.getheader("Content-Encoding") or "").lower() == "gzip":
                body = gzip.decompress(body)
            if (r.getheader("Connection") or "").lower() == "close":
                conn.close()
            else:
                _POOL.give(u.scheme, u.netloc, conn)
            return r.status, body
        except (OSError, http.client.HTTPException):
            conn.close()
            if attempt:
                raise
    raise OSError("bağlantı kurulamadı")


class BridgeError(Exception):
    def __init__(self, status, msg):
        Exception.__init__(self, msg)
        self.status = status
        self.msg = msg


# ------------------------------------------------------------------ sembol yardımcıları
_SYMFILE = None


def _symbol_file():
    """Paketlenmiş BIST sembol listesi (bir kez okunur)."""
    global _SYMFILE
    if _SYMFILE is None:
        data = None
        for p in (os.path.join(app_dir(), "bist_symbols.json"), os.path.join(resource_dir(), "bist_symbols.json")):
            try:
                with open(p, encoding="utf-8") as f:
                    data = json.load(f)
                break
            except (OSError, ValueError):
                continue
        _SYMFILE = data or {"items": []}
    return _SYMFILE


_BIST = None


def bist_codes():
    """BIST'te bilinen kodlar -> tür ('S' hisse, 'I' endeks). Liste yoksa boş sözlük."""
    global _BIST
    if _BIST is None:
        _BIST = {e["s"]: e.get("t") for e in _symbol_file().get("items", []) if e.get("t") in ("S", "I")}
    return _BIST


_RAW_RE = re.compile(r"^[A-Za-z0-9^=&\-._]{1,24}$")


def split_symbol(raw):
    """Kullanıcı girdisi -> (anahtar, tür). Tür: equities / indices / fx (BIST ve Yahoo eşlemeli), yahoo, crypto.
    Anahtarlar kanoniktir (tekrar split_symbol'e verilince aynı sonuç çıkar):
      BIST kodu 'THYAO'; Yahoo 'YAHOO:AAPL'; kripto 'BINANCE:BTCUSDT'.
    Ön ekler: idx:/fx:/eq: (BIST), yahoo:/yh:/y: (Yahoo), binance:/binancef:/coinbase:/bybit:/bybitf:/okx:/okxf:.
    Ön eksiz girdi: BIST kodu ise BIST; değilse Yahoo (AAPL, ^GSPC, BTC-USD); BTCUSDT gibi ise Binance."""
    s = (raw or "").strip()
    if not s:
        raise BridgeError(400, "Sembol boş")
    if ":" in s:
        p, rest = s.split(":", 1)
        P, rest = p.strip().upper(), rest.strip()
        if rest:
            if P in EXCH:
                if not re.match(r"^[A-Za-z0-9_\-.]{1,30}$", rest):
                    raise BridgeError(400, "Geçersiz sembol: %s" % raw)
                return "%s:%s" % (P, rest.upper()), "crypto"
            if P in ("YAHOO", "YH", "Y"):
                if not _RAW_RE.match(rest):
                    raise BridgeError(400, "Geçersiz sembol: %s" % raw)
                return "YAHOO:" + rest.upper(), "yahoo"
            kinds = {"IDX": "indices", "FX": "fx", "EQ": "equities", "FUT": "equities"}
            if P in kinds:
                return _clean(rest, raw), kinds[P]
        s = rest or s
    t = s.upper()
    if not _RAW_RE.match(t):
        raise BridgeError(400, "Geçersiz sembol: %s" % raw)
    if "^" in t or "=" in t:
        return "YAHOO:" + t, "yahoo"
    explicit_is = t.endswith(".IS")
    c = _clean(t, raw)
    if t.startswith("F_"):
        return c, "equities"
    if c in FX_SPECIAL or (len(c) == 6 and c[:3] in CCY and c[3:] in CCY):
        return c, "fx"
    known = bist_codes()
    if known.get(c) == "I" or (c.startswith("XU") and INDEX_RE.match(c)) or (explicit_is and INDEX_RE.match(c)):
        return c, "indices"
    if explicit_is or c in known or not known:
        return c, "equities"
    if re.match(r"^[A-Z0-9]{3,}(USDT|USDC|FDUSD|BUSD)$", c):
        return "BINANCE:" + c, "crypto"
    return "YAHOO:" + c, "yahoo"


def _clean(s, raw):
    s = s.strip().upper()
    if s.endswith(".IS"):
        s = s[:-3]
    if not re.match(r"^[A-Z0-9_.\-]{1,24}$", s):
        raise BridgeError(400, "Geçersiz sembol: %s" % raw)
    return s


def yahoo_symbol(s, kind):
    """(anahtar, tür) -> Yahoo kodu. Yahoo'da karşılığı olmayan kodlar için BridgeError(404)."""
    if kind == "yahoo":
        return s.split(":", 1)[1] if s.startswith("YAHOO:") else s
    if kind == "crypto":
        raise BridgeError(400, "%s bir Yahoo sembolü değil" % s)
    if kind == "fx":
        if s in FX_SPECIAL:
            return FX_SPECIAL[s]
        if len(s) == 6 and s[:3] in CCY and s[3:] in CCY:
            return s + "=X"
        raise BridgeError(404, "%s için Yahoo Finance'ta veri yok (Türkiye'ye özgü altın/döviz ürünü olabilir)" % s)
    if kind == "indices":
        if INDEX_RE.match(s):
            return s + ".IS"
        raise BridgeError(404, "%s endeksi için Yahoo Finance'ta veri yok" % s)
    if s.startswith("F_"):
        raise BridgeError(404, "VİOP vadeli kontratları (%s) Yahoo Finance'ta yok" % s)
    return s + ".IS"


def route(s, kind):
    """(anahtar, tür) -> (sağlayıcı, borsadaki sembol): ('YAHOO', 'THYAO.IS') veya ('BINANCE', 'BTCUSDT')."""
    if kind == "crypto":
        p, t = s.split(":", 1)
        return p, t
    return "YAHOO", yahoo_symbol(s, kind)


def tf_plan(prov, tf):
    """Zaman dilimi -> {base, ratio, mode}. mode: 'yahoo' (Yahoo gruplama), 'none', 'grid' (UTC ızgarası, ratio kat),
    'w'/'m'/'q' (haftalık/aylık/çeyreklik takvim gruplaması)."""
    if tf not in TF_BASE:
        raise BridgeError(400, "Bu zaman dilimi desteklenmiyor: %s" % tf)
    if prov == "YAHOO":
        base, ratio = TF_BASE[tf]
        return {"base": base, "ratio": ratio, "mode": "yahoo"}
    if prov == "COINBASE":
        table = {"1m": ("60", 1), "3m": ("60", 3), "5m": ("300", 1), "15m": ("900", 1), "30m": ("900", 2), "1h": ("3600", 1),
                 "2h": ("3600", 2), "4h": ("3600", 4), "1d": ("86400", 1), "1w": ("86400", "w"), "1M": ("86400", "m"), "3M": ("86400", "q")}
        base, r = table[tf]
        sec = CB_GRAN[base]
    else:
        nat = CRYPTO_NATIVE[prov]
        if tf == "3M":
            base, r = nat["1M"], "q"
        else:
            base, r = nat[tf], 1
        sec = NATIVE_SEC.get(base, 0)
    if isinstance(r, str):
        return {"base": base, "ratio": 1, "mode": r, "sec": sec}
    return {"base": base, "ratio": r, "mode": "grid" if r > 1 else "none", "sec": sec}


# ------------------------------------------------------------------ Yahoo yanıtı -> mumlar
def _day_floor(ts_sec, off):
    return ((ts_sec + off) // DAY) * DAY


def _snap_daily(ts_sec, off, base):
    """Günlük/haftalık/aylık/çeyreklik mumun zamanı: yerel takvim gününün UTC gece yarısı (sn)."""
    day = (ts_sec + off) // DAY
    d = EPOCH + _dt.timedelta(days=int(day))
    if base == "1wk":
        d = d - _dt.timedelta(days=d.weekday())
    elif base == "1mo":
        d = d.replace(day=1)
    elif base == "3mo":
        d = d.replace(month=3 * ((d.month - 1) // 3) + 1, day=1)
    return (d - EPOCH).days * DAY


def parse_chart(js, base):
    """Yahoo chart yanıtı -> (meta, [(t_sn, o, h, l, c, v), ...] zamana göre sıralı).
    Wickline normalizeChart'ın karşılığı: boş satırları at, gün sonu 'kapanış' noktasını katla,
    canlı noktayı kendi mumuna yapıştır, günlük+ için yerel gün sınırına oturt."""
    res = ((js or {}).get("chart") or {}).get("result")
    if not res:
        err = ((js or {}).get("chart") or {}).get("error") or {}
        raise BridgeError(404, err.get("description") or "Veri bulunamadı")
    r = res[0]
    meta = r.get("meta") or {}
    off = int(meta.get("gmtoffset") or 0)
    ts = r.get("timestamp") or []
    q = ((r.get("indicators") or {}).get("quote") or [{}])[0] or {}
    O, H, L, C, V = (q.get(k) or [] for k in ("open", "high", "low", "close", "volume"))

    def at(a, i):
        return a[i] if i < len(a) else None

    daily = base in DAILY_BASES
    rows = []
    for i, t in enumerate(ts):
        o, h, l, c = at(O, i), at(H, i), at(L, i), at(C, i)
        if o is None or h is None or l is None or c is None:
            continue
        v = at(V, i) or 0
        rows.append([_snap_daily(t, off, base) if daily else int(t), float(o), float(h), float(l), float(c), float(v)])
    rows.sort(key=lambda x: x[0])
    spacing = BASE_SEC.get(base, 0)
    out = []
    for r_ in rows:
        prev = out[-1] if out else None
        if daily:
            if prev and prev[0] == r_[0]:                   # aynı dönem iki kez gelirse birleştir
                prev[2] = max(prev[2], r_[2]); prev[3] = min(prev[3], r_[3]); prev[4] = r_[4]; prev[5] = max(prev[5], r_[5])
            else:
                out.append(r_)
            continue
        if prev:
            gap = r_[0] - prev[0]
            if gap < spacing:                                # canlı/kapanış noktası: öncekiyle birleştir
                prev[2] = max(prev[2], r_[2]); prev[3] = min(prev[3], r_[3]); prev[4] = r_[4]; prev[5] = max(prev[5], r_[5])
                continue
            if gap % spacing:                                # ızgaraya oturmayan canlı nokta: kendi mumuna yapıştır
                r_[0] = prev[0] + (gap // spacing) * spacing
                if r_[0] == prev[0]:
                    prev[2] = max(prev[2], r_[2]); prev[3] = min(prev[3], r_[3]); prev[4] = r_[4]; prev[5] = max(prev[5], r_[5])
                    continue
        out.append(r_)
    if not daily:                                            # seans sonu sıfır hacimli düz 'resmi kapanış' noktası
        keep = []
        for i, b in enumerate(out):
            prev = keep[-1] if keep else None
            nxt = out[i + 1] if i + 1 < len(out) else None
            close_print = (b[5] == 0 and b[1] == b[4] and b[2] == b[3] and prev is not None and prev[5] > 0
                           and (nxt is None or _day_floor(nxt[0], off) != _day_floor(b[0], off)))
            if close_print:
                prev[4] = b[4]; prev[2] = max(prev[2], b[4]); prev[3] = min(prev[3], b[4])
            else:
                keep.append(b)
        out = keep
    return meta, [tuple(x) for x in out]


def aggregate(rows, base, ratio, off):
    """Taban mumları `ratio` katı zaman dilimine gruplar (3dk <- 1dk, 2sa/4sa <- 1sa).
    Dakikalık tabanlarda saat ızgarasına, saatlik tabanlarda her günün ilk mumuna (seans açılışına) hizalanır."""
    if ratio == 1 or not rows:
        return list(rows)
    sec = BASE_SEC[base] * ratio
    out, cur, cur_day, anchor = [], None, None, 0
    for t, o, h, l, c, v in rows:
        if base == "60m":
            day = (t + off) // DAY
            if day != cur_day:
                cur_day, anchor = day, t
            b = anchor + ((t - anchor) // sec) * sec
        else:
            b = ((t + off) // sec) * sec - off
        if cur is not None and cur[0] == b:
            cur[2] = max(cur[2], h); cur[3] = min(cur[3], l); cur[4] = c; cur[5] += v
        else:
            cur = [b, o, h, l, c, v]
            out.append(cur)
    return [tuple(x) for x in out]


def agg_grid(rows, sec):
    """UTC ızgarasına göre grupla (kripto: 3dk <- 1dk, 30dk <- 15dk, 2sa/4sa <- 1sa)."""
    out, cur = [], None
    for t, o, h, l, c, v in rows:
        b = (t // sec) * sec
        if cur is not None and cur[0] == b:
            cur[2] = max(cur[2], h); cur[3] = min(cur[3], l); cur[4] = c; cur[5] += v
        else:
            cur = [b, o, h, l, c, v]
            out.append(cur)
    return [tuple(x) for x in out]


def agg_cal(rows, kind):
    """Günlük/aylık mumları takvim haftasına (pazartesi), aya veya çeyreğe grupla."""
    out, cur = [], None
    for t, o, h, l, c, v in rows:
        d = EPOCH + _dt.timedelta(days=int(t // DAY))
        if kind == "w":
            d = d - _dt.timedelta(days=d.weekday())
        elif kind == "m":
            d = d.replace(day=1)
        else:
            d = d.replace(month=3 * ((d.month - 1) // 3) + 1, day=1)
        b = (d - EPOCH).days * DAY
        if cur is not None and cur[0] == b:
            cur[2] = max(cur[2], h); cur[3] = min(cur[3], l); cur[4] = c; cur[5] += v
        else:
            cur = [b, o, h, l, c, v]
            out.append(cur)
    return [tuple(x) for x in out]


# ------------------------------------------------------------------ seri (bir sembolün bir taban aralığı)
class Series(object):
    def __init__(self, prov, ticker, base):
        self.prov, self.ticker, self.base = prov, ticker, base
        self.rows = {}              # t_sn -> (o, h, l, c, v)
        self.meta = {}
        self.cursor = None          # en eski istenen an (sn): daha eski pencereler buradan sürer
        self.exhausted = False
        self.tail_at = 0.0          # kuyruk en son ne zaman tazelendi
        self.lock = threading.RLock()
        self._sorted = None

    def merge(self, rows):
        with self.lock:
            for t, o, h, l, c, v in rows:
                self.rows[t] = (o, h, l, c, v)
            self._sorted = None

    def sorted_rows(self):
        with self.lock:
            if self._sorted is None:
                self._sorted = [(t,) + self.rows[t] for t in sorted(self.rows)]
            return self._sorted

    @property
    def off(self):
        return int(self.meta.get("gmtoffset") or 0)


class Sub(object):
    def __init__(self, sym, tf):
        self.sym, self.tf = sym, tf
        self.q = queue.Queue(maxsize=500)
        self.sent = {}              # t -> son gönderilen (o,h,l,c,v)

    def push(self, ev):
        try:
            self.q.put_nowait(ev)
        except queue.Full:
            try:
                self.q.get_nowait()
                self.q.put_nowait(ev)
            except Exception:  # noqa: BLE001
                pass


class QSub(object):
    """İzleme listesi kotasyon aboneliği: ilgilendiği semboller değişince 'dirty' olur, SSE döngüsü uyanır."""
    def __init__(self, syms):
        self.syms = list(syms)
        self.dirty = set()
        self.lock = threading.Lock()
        self.ev = threading.Event()

    def mark(self, sym):
        with self.lock:
            self.dirty.add(sym)
        self.ev.set()

    def take(self):
        with self.lock:
            d, self.dirty = self.dirty, set()
        return d


class Bridge(object):
    def __init__(self):
        self.lock = threading.RLock()
        self.subs = []              # aktif mum SSE aboneleri
        self.qsubs = []             # izleme listesi kotasyon aboneleri
        self.recent = {}            # sembol -> son grafik isteği zamanı
        self.kind = {}              # sembol -> tür
        self.watch = {}             # sembol -> son kotasyon isteği
        self.series = OrderedDict()  # (yahoo kodu, taban) -> Series
        self.qcache = {}            # sembol -> (zaman, {last, prev, t})
        self._allq = {}             # sağlayıcı -> (zaman, {ticker: (last, prev)}) toplu ticker önbelleği
        self._mk = {}               # sağlayıcı -> (zaman, piyasa listesi)
        self.ticks = 0
        self.last_tick = 0.0
        self.bg = False             # Android: arka planda yalnız alarm sembolleri izlenir
        self.alarm_syms = set()
        self.alarm_on = False
        self.sym_t = {}             # sembol -> son güncelleme zamanı
        self.rng = {}               # sembol -> [en düşük, en yüksek] görülen fiyat (son okumadan beri)
        self._sym = None
        self._thread = None
        self._wake = threading.Event()
        self._halt = threading.Event()
        self._http = threading.Semaphore(6)
        self._pool_ex = None
        self._penalty = 1.0         # istek sınırı (429) aşılınca yoklama aralığı katsayısı
        self._penalty_t = 0.0
        self._kick_q = False
        self.err = None

    # ---------------------------------------------------------- HTTP
    def _qpool(self):
        if getattr(self, "_qpool_ex", None) is None:
            self._qpool_ex = ThreadPoolExecutor(max_workers=3, thread_name_prefix="yq")
        return self._qpool_ex

    def _quote_safe(self, s):
        try:
            self._fetch_quotes([s])
        except Exception:  # noqa: BLE001
            pass

    def _pool(self):
        if self._pool_ex is None:
            self._pool_ex = ThreadPoolExecutor(max_workers=6, thread_name_prefix="yh")
        return self._pool_ex

    def _get_json(self, path_q, timeout=12):
        """Yahoo'dan JSON alır (iki sunucuyu dener). 404 -> BridgeError(404); 429/5xx -> BridgeError(503/502)."""
        last = None
        for host in YAHOO_HOSTS:
            try:
                with self._http:
                    code, raw = http_get("https://%s%s" % (host, path_q), {"User-Agent": UA, "Accept": "application/json"}, timeout)
            except (OSError, http.client.HTTPException) as e:
                last = BridgeError(502, "Yahoo'ya bağlanılamadı: %s" % str(e)[:120])
                continue
            body = None
            try:
                body = json.loads(raw.decode("utf-8", "replace"))
            except ValueError:
                pass
            if code == 200 and body is not None:
                self._penalty = max(1.0, self._penalty * 0.9) if time.time() - self._penalty_t > 30 else self._penalty
                return body
            if code == 429:
                self._penalty = min(8.0, self._penalty * 2)
                self._penalty_t = time.time()
                last = BridgeError(503, "Yahoo istek sınırına takıldı; birkaç saniye sonra yeniden denenecek")
                continue
            if code in (400, 404, 422):
                desc = (((body or {}).get("chart") or {}).get("error") or {}).get("description") or "Yahoo HTTP %d" % code
                raise BridgeError(404, desc)
            last = BridgeError(502, "Yahoo HTTP %d" % code)
        raise last or BridgeError(502, "Yahoo isteği başarısız")

    def _chart(self, ysym, base, p1=None, p2=None, rng=None):
        q = {"interval": base, "includePrePost": "false"}
        if rng:
            q["range"] = rng
        else:
            q["period1"], q["period2"] = str(int(p1)), str(int(p2))
        js = self._get_json("/v8/finance/chart/%s?%s" % (urllib.parse.quote(ysym, safe=""), urllib.parse.urlencode(q)))
        return parse_chart(js, base)

    # ---------------------------------------------------------- yükleme / durum
    def load(self):
        return True

    def has_session(self):
        return True                 # giriş gerekmez

    def start(self, symbol=None):
        """Yoklama iş parçacığını başlatır (yoksa)."""
        with self.lock:
            if self._thread is None or not self._thread.is_alive():
                self._halt.clear()
                self._thread = threading.Thread(target=self._loop, daemon=True, name="yahoo-poll")
                self._thread.start()
        return self.status()

    def stop(self):
        self._halt.set()
        self._wake.set()
        t = self._thread
        if t is not None and t is not threading.current_thread():
            t.join(timeout=3)
        self._thread = None

    def _live(self):
        t = self._thread
        return t is not None and t.is_alive()

    def set_background(self, flag):
        with self.lock:
            flag = bool(flag)
            if self.bg == flag:
                return
            self.bg = flag
        self._kick()

    def take_range(self, sym):
        with self.lock:
            return self.rng.pop(sym, None)

    def set_alarm_symbols(self, raws, active):
        clean = set()
        for raw in raws:
            try:
                s, k = split_symbol(raw)
            except BridgeError:
                continue
            self.kind.setdefault(s, k)
            clean.add(s)
        with self.lock:
            self.alarm_syms = clean
            self.alarm_on = bool(active)
        self._kick()

    def _kick(self):
        self._kick_q = True
        self._wake.set()

    def status(self):
        with self.lock:
            syms = sorted(set(s.sym for s in self.subs) | set(self.recent))
        age = (time.time() - self.last_tick) if self.last_tick else None
        st = {"available": True, "session": True, "source": "yahoo", "delayed": True, "symbols": syms,
              "ticks": self.ticks, "lastTickAge": age, "state": "off", "message": ""}
        if self._live():
            if age is None:
                st["state"] = "connecting"
            elif age < 120:
                st["state"] = "live"
            else:
                st.update(state="idle", message="Son veri %d sn önce (piyasa kapalı olabilir)" % int(age))
        return st

    # ---------------------------------------------------------- seriler
    def _series_for(self, prov, ticker, base):
        key = (prov, ticker, base)
        with self.lock:
            ser = self.series.get(key)
            if ser is None:
                ser = Series(prov, ticker, base)
                self.series[key] = ser
                while len(self.series) > SERIES_KEEP:
                    self.series.popitem(last=False)
            else:
                self.series.move_to_end(key)
            return ser

    def _ensure_head(self, ser):
        """Seri ilk kez isteniyorsa en yeni pencereyi/sayfayı, bayatsa yalnızca kuyruğu getirir."""
        with ser.lock:
            now = time.time()
            if ser.cursor is None and not ser.exhausted:
                if ser.prov != "YAHOO":
                    rows, more = self._crypto_page(ser.prov, ser.ticker, ser.base)
                    ser.merge(rows)
                    ser.cursor = rows[0][0] * 1000 if rows else 0
                    ser.exhausted = (not more) or not rows
                elif ser.base in DAILY_BASES:
                    meta, rows = self._chart(ser.ticker, ser.base, 0, now + 3600)
                    ser.exhausted = True
                    ser.cursor = 0
                    ser.meta = meta or ser.meta
                    ser.merge(rows)
                else:
                    limit = now - MAX_DAYS[ser.base] * DAY
                    p2 = now + 3600
                    p1 = max(p2 - SPAN_DAYS[ser.base] * DAY, limit)
                    meta, rows = self._chart(ser.ticker, ser.base, p1, p2)
                    ser.cursor = p1
                    ser.exhausted = p1 <= limit + 7200
                    ser.meta = meta or ser.meta
                    ser.merge(rows)
                ser.tail_at = time.time()
            elif now - ser.tail_at > 10:
                self._refresh_tail(ser)

    def _refresh_tail(self, ser):
        with ser.lock:
            if ser.prov != "YAHOO":
                rows, _more = self._crypto_page(ser.prov, ser.ticker, ser.base, limit=5)
                ser.merge(rows)
                ser.tail_at = time.time()
                return None
            rng = TAIL_RANGE[ser.base]
            if ser.base in BASE_SEC and time.time() - ser.tail_at > 3 * 3600:
                rng = "5d"
            meta, rows = self._chart(ser.ticker, ser.base, rng=rng)
            if meta:
                ser.meta = meta
            ser.merge(rows)
            ser.tail_at = time.time()
            return meta

    def _older(self, ser):
        """Bir pencere/sayfa daha eski veri getirir; kaynağın sınırına ulaşınca seriyi 'tükenmiş' işaretler."""
        with ser.lock:
            if ser.exhausted:
                return False
            if ser.prov != "YAHOO":
                if not ser.cursor:
                    ser.exhausted = True
                    return False
                rows, more = self._crypto_page(ser.prov, ser.ticker, ser.base, before_ms=ser.cursor)
                if not rows:
                    ser.exhausted = True
                    return False
                ser.merge(rows)
                ser.cursor = rows[0][0] * 1000
                if not more:
                    ser.exhausted = True
                return True
            if ser.base in DAILY_BASES:
                ser.exhausted = True
                return False
            limit = time.time() - MAX_DAYS[ser.base] * DAY
            p2 = ser.cursor
            if p2 is None or p2 <= limit:
                ser.exhausted = True
                return False
            p1 = max(p2 - SPAN_DAYS[ser.base] * DAY, limit)
            try:
                meta, rows = self._chart(ser.ticker, ser.base, p1, p2)
            except BridgeError as e:
                if e.status == 404:                      # Yahoo bu kadar eski gün içi veri vermiyor
                    ser.exhausted = True
                    return False
                raise
            ser.merge(rows)
            ser.cursor = p1
            if p1 <= limit + 7200:
                ser.exhausted = True
            return True

    def _agg(self, ser, plan):
        """Serinin taban mumlarını istenen zaman dilimine gruplar."""
        rows = ser.sorted_rows()
        m = plan["mode"]
        if m == "yahoo":
            return aggregate(rows, ser.base, plan["ratio"], ser.off)
        if m == "none":
            return list(rows)
        if m == "grid":
            return agg_grid(rows, plan["sec"] * plan["ratio"])
        return agg_cal(rows, m)

    # ---------------------------------------------------------- kripto borsaları (Binance / Coinbase / Bybit / OKX)
    def _http_json(self, urls, timeout=12, name="Kaynak"):
        """Genel bir JSON uç noktası (ilk yanıt veren adres); hata gövdesini mesaja çevirir."""
        last = None
        for u in urls:
            try:
                with self._http:
                    code, raw = http_get(u, {"User-Agent": UA, "Accept": "application/json"}, timeout)
            except (OSError, http.client.HTTPException) as e:
                last = BridgeError(502, "%s'a bağlanılamadı: %s" % (name, str(e)[:100]))
                continue
            body = None
            try:
                body = json.loads(raw.decode("utf-8", "replace"))
            except ValueError:
                pass
            if code == 200 and body is not None:
                return body
            msg = (body.get("msg") or body.get("message") or body.get("retMsg")) if isinstance(body, dict) else None
            if code in (403, 451):
                last = BridgeError(502, "%s bu ağdan/bölgeden erişilemiyor (HTTP %d)" % (name, code))
            elif code == 429:
                self._penalty = min(8.0, self._penalty * 2)
                self._penalty_t = time.time()
                last = BridgeError(503, "%s istek sınırına takıldı; birkaç saniye sonra yeniden denenecek" % name)
            elif code in (400, 404):
                raise BridgeError(404, "%s: %s" % (name, msg or "sembol bulunamadı"))
            else:
                last = BridgeError(502, "%s HTTP %d" % (name, code))
        raise last or BridgeError(502, "%s isteği başarısız" % name)

    def _crypto_page(self, prov, ticker, native, before_ms=None, limit=None):
        """Bir mum sayfası -> (satırlar [(t_sn,o,h,l,c,v)] eskiden yeniye, daha eski veri olabilir mi).
        before_ms verilirse yalnızca o andan ESKİ mumlar."""
        name = EXCH[prov]
        n = limit or (300 if prov in ("OKX", "OKXF", "COINBASE") else 1000)
        f = float
        if prov in BINANCE_REST:
            path = "%s?symbol=%s&interval=%s&limit=%d" % ("/api/v3/klines" if prov == "BINANCE" else "/fapi/v1/klines",
                                                         urllib.parse.quote(ticker), native, n)
            if before_ms:
                path += "&endTime=%d" % (before_ms - 1)
            data = self._http_json([h + path for h in BINANCE_REST[prov]], name=name)
            rows = [(int(k[0]) // 1000, f(k[1]), f(k[2]), f(k[3]), f(k[4]), f(k[5])) for k in data]
            return rows, len(data) >= n
        if prov in ("BYBIT", "BYBITF"):
            path = "/v5/market/kline?category=%s&symbol=%s&interval=%s&limit=%d" % (
                "linear" if prov == "BYBITF" else "spot", urllib.parse.quote(ticker), native, n)
            if before_ms:
                path += "&end=%d" % (before_ms - 1)
            body = self._http_json([h + path for h in BYBIT_REST], name=name)
            if body.get("retCode") not in (0, None):
                raise BridgeError(404, "%s: %s" % (name, body.get("retMsg") or "hata"))
            lst = (body.get("result") or {}).get("list") or []
            rows = [(int(k[0]) // 1000, f(k[1]), f(k[2]), f(k[3]), f(k[4]), f(k[5])) for k in reversed(lst)]
            return rows, len(lst) >= n
        if prov in ("OKX", "OKXF"):
            inst = urllib.parse.quote(ticker + ("-SWAP" if prov == "OKXF" else ""))
            after = "&after=%d" % before_ms if before_ms else ""
            body = self._http_json([h + "/api/v5/market/candles?instId=%s&bar=%s&limit=%d%s" % (inst, native, n, after) for h in OKX_REST], name=name)
            if str(body.get("code", "0")) != "0":
                raise BridgeError(404, "%s: %s" % (name, body.get("msg") or "hata"))
            lst = body.get("data") or []
            older = False
            if not lst and before_ms:                    # son 1440 mumdan eskisi history-candles'ta
                body = self._http_json([h + "/api/v5/market/history-candles?instId=%s&bar=%s&limit=100%s" % (inst, native, after) for h in OKX_REST], name=name)
                lst = body.get("data") or []
                older = True
            vi = 6 if prov == "OKXF" else 5              # vadelide 5. alan kontrat, 6. alan coin miktarı
            rows = [(int(k[0]) // 1000, f(k[1]), f(k[2]), f(k[3]), f(k[4]), f(k[vi])) for k in reversed(lst)]
            return rows, (len(lst) >= 100 if older else len(lst) > 0)
        if prov == "COINBASE":
            g = CB_GRAN[native]
            end = (before_ms / 1000.0 - 1) if before_ms else time.time() + g
            start = end - (limit or 300) * g
            iso = lambda x: _dt.datetime.fromtimestamp(x, _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")  # noqa: E731
            data = self._http_json(["%s/products/%s/candles?granularity=%d&start=%s&end=%s" % (COINBASE_REST, urllib.parse.quote(ticker), g, iso(start), iso(end))], name=name)
            rows = sorted((int(k[0]), f(k[3]), f(k[2]), f(k[1]), f(k[4]), f(k[5])) for k in data)
            return rows, len(rows) > 0
        raise BridgeError(400, "Bilinmeyen kaynak: %s" % prov)

    # ---------------------------------------------------------- mum isteği
    def bars(self, symbol, tf, count=300, before=None, track=True):
        """count adet mum döndürür. before (ms) verilirse o mumdan ÖNCEKİ mumlar (geriye doğru sayfalama)."""
        s, k = split_symbol(symbol)
        prov, tk = route(s, k)
        plan = tf_plan(prov, tf)
        count = max(20, min(int(count or 300), 1000))
        if track:
            with self.lock:
                self.kind.setdefault(s, k)
                self.recent[s] = time.time()
                if len(self.recent) > 60:
                    for x in sorted(self.recent, key=self.recent.get)[:20]:
                        self.recent.pop(x, None)
        ser = self._series_for(prov, tk, plan["base"])
        qf = None
        if before is None and track and s not in self.qcache:   # önceki kapanış için kotasyonu mum isteğiyle PARALEL al
            qf = self._qpool().submit(self._quote_safe, s)
        self._ensure_head(ser)
        drop = plan["mode"] in ("grid", "w", "m", "q") or (plan["mode"] == "yahoo" and plan["ratio"] > 1)
        for _guard in range(60):
            agg = self._agg(ser, plan)
            if drop and not ser.exhausted and agg:
                agg = agg[1:]                          # kesilmiş (eksik) ilk grup mumunu at
            ms = [x[0] * 1000 for x in agg]
            cut = len(ms) if before is None else bisect.bisect_left(ms, int(before))
            if cut >= count or ser.exhausted:
                break
            if not self._older(ser):
                break
        agg, ms = agg[:cut], ms[:cut]
        agg, ms = agg[-count:], ms[-count:]
        out = {"t": ms, "o": [x[1] for x in agg], "h": [x[2] for x in agg], "l": [x[3] for x in agg],
               "c": [x[4] for x in agg], "v": [x[5] for x in agg]}
        if not ms:
            if before is not None:
                out.update(symbol=s, tf=tf, q=None, source=prov.lower(), end=True)
                return out
            raise BridgeError(404, "%s için mum bulunamadı" % s)
        q = None
        if before is None:
            if qf is not None:
                try:
                    qf.result(timeout=15)
                except Exception:  # noqa: BLE001
                    pass
            q = self._q_for(s, ser)
        out.update(symbol=s, tf=tf, q=q, source=prov.lower())
        return out

    def bars_span(self, symbol, tf, total=None, start_ms=None, end_ms=None, warm=0, track=True, max_pages=80):
        """Birden çok sayfayı geriye doğru birleştirir (tarama / ilk yükleme / tarih aralığı)."""
        total = min(int(total), 30000) if total else None
        warm = max(0, int(warm or 0))
        acc, pages = None, 0
        before = int(end_ms) + 1 if end_ms is not None else None
        while True:
            r = self.bars(symbol, tf, count=1000, before=before, track=track and before is None)
            if acc is None:
                acc = r
            else:
                for key in ("t", "o", "h", "l", "c", "v"):
                    acc[key] = r[key] + acc[key]
            pages += 1
            if r.get("end") or not r["t"]:
                break
            if total is not None and len(acc["t"]) >= total:
                break
            if start_ms is not None and bisect.bisect_left(acc["t"], int(start_ms)) >= warm:
                break
            if total is None and start_ms is None:
                break
            if pages >= max_pages:
                break
            before = acc["t"][0]
        if total is not None:
            for key in ("t", "o", "h", "l", "c", "v"):
                acc[key] = acc[key][-total:]
        acc.pop("end", None)
        acc["pages"] = pages
        return acc

    # ---------------------------------------------------------- sembol listesi
    def symbols(self):
        """BIST hisseleri + endeksler + döviz/emtia (paketlenmiş liste; ağ gerekmez)."""
        with self.lock:
            if self._sym is not None:
                return self._sym
        data = _symbol_file()
        if not data.get("items"):
            raise BridgeError(500, "bist_symbols.json bulunamadı (uygulama klasörüne konmalı)")
        items = []
        for e in data.get("items", []):
            t, s = e.get("t"), e.get("s", "")
            if t == "I" and s not in YAHOO_INDICES:
                continue
            if t == "X" and not (s in FX_SPECIAL or (len(s) == 6 and s[:3] in CCY and s[3:] in CCY)):
                continue
            items.append({k: v for k, v in e.items() if k != "fc"})
        res = {"at": int(data.get("at") or time.time()), "items": items}
        with self.lock:
            for e in items:
                self.kind.setdefault(e["s"], "fx" if e["t"] == "X" else "indices" if e["t"] == "I" else "equities")
            self._sym = res
        return res

    def curated(self):
        """Wickline'ın seçme enstrüman grupları (dünya endeksleri, ABD/Avrupa/Asya hisseleri, forex, emtia, kripto...)."""
        for p in (os.path.join(app_dir(), "world_markets.json"), os.path.join(resource_dir(), "world_markets.json")):
            try:
                with open(p, encoding="utf-8") as f:
                    return json.load(f)
            except (OSError, ValueError):
                continue
        raise BridgeError(500, "world_markets.json bulunamadı (uygulama klasörüne konmalı)")

    # ---------------------------------------------------------- piyasa listeleri ve arama
    @staticmethod
    def _pair_desc(tk, perp=False):
        """BTCUSDT -> 'BTC/USDT'; BTC-USDT -> 'BTC/USDT'. Vadeli sözleşmelere ' Perp' eklenir."""
        if "-" in tk:
            d = tk.replace("-", "/")
        else:
            d = tk
            for q in QUOTE_SUFFIX:
                if tk.endswith(q) and len(tk) > len(q):
                    d = tk[:-len(q)] + "/" + q
                    break
        return d + (" Perp" if perp else "")

    def _build_market(self, prov):
        """Bir borsanın tüm işlem gören çiftleri, 24s hacme göre sıralı: [{s, d, v}]."""
        name, f = EXCH[prov], float
        rows = []                                        # (ticker, hacim)
        if prov == "BINANCE":
            for r in self._http_json([h + "/api/v3/ticker/24hr?type=MINI" for h in BINANCE_REST[prov]], timeout=25, name=name):
                rows.append((r["symbol"], f(r.get("quoteVolume") or 0)))
        elif prov == "BINANCEF":
            for r in self._http_json([h + "/fapi/v1/ticker/24hr" for h in BINANCE_REST[prov]], timeout=25, name=name):
                if "_" not in r["symbol"]:               # tarihli vadeli sözleşmeleri atla
                    rows.append((r["symbol"], f(r.get("quoteVolume") or 0)))
        elif prov in ("BYBIT", "BYBITF"):
            body = self._http_json([h + "/v5/market/tickers?category=" + ("linear" if prov == "BYBITF" else "spot") for h in BYBIT_REST], timeout=25, name=name)
            for r in (body.get("result") or {}).get("list") or []:
                if prov == "BYBITF" and "-" in r["symbol"]:
                    continue
                rows.append((r["symbol"], f(r.get("turnover24h") or 0)))
        elif prov in ("OKX", "OKXF"):
            body = self._http_json([h + "/api/v5/market/tickers?instType=" + ("SWAP" if prov == "OKXF" else "SPOT") for h in OKX_REST], timeout=25, name=name)
            for r in body.get("data") or []:
                tk = r["instId"][:-5] if r["instId"].endswith("-SWAP") else r["instId"]
                vol = f(r.get("volCcy24h") or 0)
                rows.append((tk, vol * (f(r.get("last") or 0) if prov == "OKXF" else 1)))
        else:                                            # COINBASE
            prods = self._http_json([COINBASE_REST + "/products"], timeout=25, name=name)
            vol = {}
            try:
                st = self._http_json([COINBASE_REST + "/products/stats"], timeout=25, name=name)
                for pid, v in st.items():
                    h = v.get("stats_24hour") or {}
                    vol[pid] = f(h.get("volume") or 0) * f(h.get("last") or 0)
            except (BridgeError, AttributeError, ValueError):
                pass
            for p in prods:
                if p.get("status") == "online" and not p.get("trading_disabled"):
                    rows.append((p["id"], vol.get(p["id"], 0.0)))
        rows = [(t, v) for t, v in rows if v > 0 or prov == "COINBASE"]
        rows.sort(key=lambda x: -x[1])
        perp = prov.endswith("F")
        return [{"s": "%s:%s" % (prov, t), "d": self._pair_desc(t, perp), "v": v} for t, v in rows]

    def _market_all(self, prov, quiet=False):
        c = self._mk.get(prov)
        if c and time.time() - c[0] < LIST_TTL:
            return c[1]
        try:
            items = self._build_market(prov)
        except (BridgeError, KeyError, ValueError, TypeError) as e:
            self._mk[prov] = (time.time() - LIST_TTL + 60, c[1] if c else [])   # 1 dk sonra yeniden dene
            if quiet:
                return c[1] if c else []
            raise e if isinstance(e, BridgeError) else BridgeError(502, "%s listesi alınamadı" % EXCH[prov])
        self._mk[prov] = (time.time(), items)
        return items

    def market(self, mid, limit=300):
        """Bir borsanın en çok işlem gören çiftleri (izleme listesi grubu)."""
        prov = (mid or "").upper()
        if prov not in EXCH:
            raise BridgeError(404, "Bilinmeyen piyasa: %s" % mid)
        items = self._market_all(prov)
        return {"id": mid.lower(), "total": len(items), "items": [{"s": e["s"], "d": e["d"]} for e in items[:max(10, min(int(limit or 300), 1000))]]}

    def search(self, q):
        """Tek kutudan arama: Yahoo (dünya hisse/ETF/endeks/forex/vadeli) + tüm kripto borsaları. Yerel BIST listesi arayüzde aranır."""
        q = (q or "").strip()
        qn = re.sub(r"[\s/_\-]", "", q.upper())
        if len(qn) < 2:
            return {"q": q, "items": []}
        out = []

        def yahoo():
            js = self._get_json("/v1/finance/search?" + urllib.parse.urlencode(
                {"q": q, "quotesCount": "25", "newsCount": "0", "listsCount": "0", "enableFuzzyQuery": "false"}), timeout=10)
            rows = []
            for x in js.get("quotes") or []:
                sym = x.get("symbol")
                if not sym or x.get("quoteType") == "OPTION":
                    continue
                name = x.get("shortname") or x.get("longname") or sym
                ex = x.get("exchDisp") or x.get("exchange") or ""
                if sym.endswith(".IS") and bist_codes().get(sym[:-3]):
                    rows.append({"s": sym[:-3], "d": name, "x": "BIST", "t": "S"})
                else:
                    rows.append({"s": "YAHOO:" + sym.upper(), "d": ("%s · %s" % (name, ex)) if ex else name, "x": ex or "Yahoo", "t": x.get("typeDisp") or x.get("quoteType") or ""})
            return rows

        def crypto(prov):
            hits = []
            for e in self._market_all(prov, quiet=True):
                tk = e["s"].split(":", 1)[1]
                if qn in tk.replace("-", "") or qn in e["d"].upper().replace("/", "").replace(" ", ""):
                    hits.append({"s": e["s"], "d": e["d"], "x": EXCH[prov], "t": "C"})
                    if len(hits) >= 8:
                        break
            return hits

        def safe(fn, *a):
            try:
                return fn(*a)
            except (BridgeError, KeyError, ValueError, TypeError):
                return []

        futs = [self._pool().submit(safe, yahoo)] + [self._pool().submit(safe, crypto, p) for p in EXCH]
        for fu in futs:
            out.extend(fu.result(timeout=40))
        return {"q": q, "items": out}

    # ---------------------------------------------------------- kotasyon
    def _q_from_meta(self, s, meta):
        last = meta.get("regularMarketPrice")
        if not isinstance(last, (int, float)) or last <= 0:
            return None
        prev = meta.get("chartPreviousClose")
        c = self.qcache.get(s)
        if c and isinstance(c[1].get("prev"), (int, float)) and c[1]["prev"] > 0:
            prev = c[1]["prev"]
        elif not isinstance(prev, (int, float)):
            prev = meta.get("previousClose")
        return {"last": last, "bid": None, "ask": None, "prev": prev if isinstance(prev, (int, float)) and prev > 0 else None}

    def _q_for(self, s, ser):
        """Grafik yanıtına/olayına eklenen kotasyon: Yahoo'da grafik meta'sı, kriptoda son mum kapanışı."""
        if ser.prov == "YAHOO":
            return self._q_from_meta(s, ser.meta)
        rows = ser.sorted_rows()
        if not rows:
            return None
        c = self.qcache.get(s)
        prev = c[1].get("prev") if c else None
        return {"last": rows[-1][4], "bid": None, "ask": None, "prev": prev if isinstance(prev, (int, float)) and prev > 0 else None}

    def _fetch_quotes(self, syms):
        """Fiyat + önceki kapanış (Yahoo: anahtarsız spark; kripto: borsanın 24s ticker'ı). Önbelleği günceller; değişenleri döndürür."""
        yahoo, crypto = {}, {}
        for s in syms:
            try:
                k = self.kind.get(s) or split_symbol(s)[1]
                prov, tk = route(s, k)
            except BridgeError:
                continue
            if prov == "YAHOO":
                yahoo[tk] = s
            else:
                crypto.setdefault(prov, {})[tk] = s
        changed = set()
        now = time.time()

        def put(s, price, prev, rt):
            old = self.qcache.get(s)
            self.qcache[s] = (now, {"last": price, "prev": prev, "t": rt})
            if old is None or old[1].get("last") != price or old[1].get("prev") != prev:
                changed.add(s)
            self._note_price(s, price, now)

        for prov, m in crypto.items():
            try:
                for tk, (last, prev) in self._crypto_quotes(prov, list(m)).items():
                    if tk in m and last > 0:
                        put(m[tk], last, prev if prev and prev > 0 else None, None)
            except (BridgeError, KeyError, ValueError, TypeError):
                continue                                 # kotasyon yardımcıdır: biçim/ağ hatası mum isteğini düşürmez
        keys = list(yahoo)
        chunks = [keys[i:i + 20] for i in range(0, len(keys), 20)]

        def one(ch):
            try:
                js = self._get_json("/v7/finance/spark?symbols=%s&range=1d&interval=1d" % urllib.parse.quote(",".join(ch), safe=","), timeout=15)
            except BridgeError:
                return []
            out = []
            for r in ((js.get("spark") or {}).get("result") or []):
                try:
                    m = r["response"][0]["meta"]
                except (KeyError, IndexError, TypeError):
                    continue
                price = m.get("regularMarketPrice")
                if not isinstance(price, (int, float)) or price <= 0:
                    continue
                prev = m.get("chartPreviousClose")
                if not isinstance(prev, (int, float)) or prev <= 0:
                    prev = m.get("previousClose")
                out.append((r.get("symbol"), price, prev if isinstance(prev, (int, float)) and prev > 0 else None, m.get("regularMarketTime")))
            return out

        results = list(self._pool().map(one, chunks)) if len(chunks) > 1 else [one(chunks[0])] if chunks else []
        for res in results:
            for ysym, price, prev, rt in res:
                s = yahoo.get(ysym)
                if s:
                    put(s, price, prev, rt)
        return changed

    def _crypto_quotes(self, prov, tickers):
        """Borsanın 24 saatlik ticker'ı -> {ticker: (son fiyat, 24s önceki açılış)}. Günlük değişim bu açılışa göredir (Wickline gibi)."""
        name, f = EXCH[prov], float
        want = set(tickers)
        out = {}
        now = time.time()
        if prov == "BINANCE":
            for i in range(0, len(tickers), 100):
                arr = urllib.parse.quote(json.dumps(tickers[i:i + 100], separators=(",", ":")))
                data = self._http_json([h + "/api/v3/ticker/24hr?type=MINI&symbols=" + arr for h in BINANCE_REST[prov]], name=name)
                for r in data:
                    out[r["symbol"]] = (f(r["lastPrice"]), f(r["openPrice"]))
            return out
        if prov == "COINBASE":
            def one(tk):
                try:
                    st = self._http_json(["%s/products/%s/stats" % (COINBASE_REST, urllib.parse.quote(tk))], name=name)
                    return tk, (f(st["last"]), f(st["open"]))
                except (BridgeError, KeyError, ValueError, TypeError):
                    return tk, None
            for tk, v in self._pool().map(one, tickers[:60]):
                if v:
                    out[tk] = v
            return out
        c = self._allq.get(prov)
        if c and now - c[0] < 4:
            allq = c[1]
        else:
            allq = {}
            if prov == "BINANCEF":
                for r in self._http_json([h + "/fapi/v1/ticker/24hr" for h in BINANCE_REST[prov]], name=name):
                    allq[r["symbol"]] = (f(r["lastPrice"]), f(r["openPrice"]))
            elif prov in ("BYBIT", "BYBITF"):
                body = self._http_json([h + "/v5/market/tickers?category=" + ("linear" if prov == "BYBITF" else "spot") for h in BYBIT_REST], name=name)
                for r in (body.get("result") or {}).get("list") or []:
                    try:
                        allq[r["symbol"]] = (f(r["lastPrice"]), f(r.get("prevPrice24h") or 0))
                    except (KeyError, ValueError):
                        continue
            else:
                body = self._http_json([h + "/api/v5/market/tickers?instType=" + ("SWAP" if prov == "OKXF" else "SPOT") for h in OKX_REST], name=name)
                for r in body.get("data") or []:
                    try:
                        tk = r["instId"][:-5] if r["instId"].endswith("-SWAP") else r["instId"]
                        allq[tk] = (f(r["last"]), f(r.get("open24h") or 0))
                    except (KeyError, ValueError):
                        continue
            self._allq[prov] = (now, allq)
        for tk in want:
            if tk in allq:
                out[tk] = allq[tk]
        return out

    def _note_price(self, s, price, now):
        with self.lock:
            self.sym_t[s] = now
            self.last_tick = now
            self.ticks += 1
            r = self.rng.get(s)
            if r is None:
                self.rng[s] = [price, price]
            else:
                r[0] = min(r[0], price)
                r[1] = max(r[1], price)

    def _quote_of(self, s):
        c = self.qcache.get(s)
        if not c:
            return None
        v = c[1]
        res = {"last": v["last"], "prev": v["prev"], "bid": None, "ask": None}
        rt = v.get("t")
        if isinstance(rt, (int, float)) and time.time() - rt > STALE_SEC:
            res["eod"] = 1                               # piyasa kapalı / bayat: alarm tetiklenmez
        return res

    def quotes(self, syms):
        """İstenen sembollerin fiyatı + önceki kapanış (yoklama yolu; tarayıcı normalde quote_subscribe akışını kullanır)."""
        clean = []
        for raw in syms[:MAX_WATCH]:
            try:
                clean.append(split_symbol(raw))
            except BridgeError:
                continue
        now = time.time()
        with self.lock:
            for s, k in clean:
                self.kind.setdefault(s, k)
                self.watch[s] = now
        missing = [s for s, _ in clean if s not in self.qcache or now - self.qcache[s][0] > QUOTE_POLL * 3]
        if missing:
            self._fetch_quotes(missing[:140])
        self.start()
        self._kick()
        out = {}
        for s, _ in clean:
            r = self._quote_of(s)
            if r is not None:
                out[s] = r
        return out

    def quote_subscribe(self, syms):
        clean, seen = [], set()
        for raw in syms[:MAX_WATCH]:
            try:
                s, k = split_symbol(raw)
            except BridgeError:
                continue
            if s not in seen:
                seen.add(s)
                clean.append((s, k))
        qs = QSub([s for s, _ in clean])
        now = time.time()
        with self.lock:
            for s, k in clean:
                self.kind.setdefault(s, k)
                self.watch[s] = now
            self.qsubs.append(qs)
        self.start()
        self._kick()
        return qs

    def quote_unsubscribe(self, qs):
        with self.lock:
            if qs in self.qsubs:
                self.qsubs.remove(qs)

    def quote_touch(self, qs):
        now = time.time()
        with self.lock:
            for s in qs.syms:
                self.watch[s] = now

    def quote_batch(self, qs, only=None):
        """Verilen (ya da tüm) semboller için güncel kotasyonlar; önbellekte olmayanlar (ilk çağrıda ≤140) hemen çekilir."""
        syms = list(only if only is not None else qs.syms)
        miss = [s for s in syms if s not in self.qcache]
        if miss:
            self._fetch_quotes(miss[:140])
        out = {}
        for s in syms:
            r = self._quote_of(s)
            if r is not None:
                out[s] = r
        return out

    # ---------------------------------------------------------- canlı akış (yoklama)
    def subscribe(self, symbol, tf):
        if tf not in TF_BASE:
            raise BridgeError(400, "Bu zaman dilimi desteklenmiyor: %s" % tf)
        s, k = split_symbol(symbol)
        route(s, k)                                      # geçersizse hemen hata
        tf_plan(route(s, k)[0], tf)
        sub = Sub(s, tf)
        with self.lock:
            self.kind[s] = k
            self.recent[s] = time.time()
            self.subs.append(sub)
        self.start()
        self._kick()
        return sub

    def unsubscribe(self, sub):
        with self.lock:
            if sub in self.subs:
                self.subs.remove(sub)

    def _loop(self):
        next_chart = next_quote = 0.0
        while not self._halt.is_set():
            try:
                now = time.time()
                forced, self._kick_q = self._kick_q, False
                if now >= next_chart or forced:
                    self._poll_charts()
                    next_chart = time.time() + CHART_POLL * self._penalty
                if now >= next_quote or forced:
                    self._poll_quotes()
                    next_quote = time.time() + QUOTE_POLL * self._penalty
            except Exception as e:  # noqa: BLE001
                print("[veri] yoklama hatası:", repr(e))
                time.sleep(2)
            self._wake.wait(0.5)
            self._wake.clear()

    def _poll_charts(self):
        with self.lock:
            if self.bg:
                return                                   # arka planda grafik akışı yok
            subs = list(self.subs)
        if not subs:
            return
        groups = {}
        for sub in subs:
            try:
                prov, tk = route(sub.sym, self.kind.get(sub.sym) or split_symbol(sub.sym)[1])
                base = tf_plan(prov, sub.tf)["base"]
            except BridgeError:
                continue
            groups.setdefault((prov, tk, base), []).append(sub)

        def work(item):
            (prov, tk, base), ss = item
            ser = self._series_for(prov, tk, base)
            try:
                if ser.cursor is None:
                    self._ensure_head(ser)
                else:
                    self._refresh_tail(ser)
            except BridgeError:
                return
            for sub in ss:
                agg = self._agg(ser, tf_plan(prov, sub.tf))[-2:]
                q = self._q_for(sub.sym, ser)
                if q:
                    self._note_price(sub.sym, q["last"], time.time())
                for t, o, h, l, c, v in agg:
                    cur = (o, h, l, c, v)
                    if sub.sent.get(t * 1000) == cur:
                        continue
                    sub.sent[t * 1000] = cur
                    if len(sub.sent) > 50:
                        for kk in sorted(sub.sent)[:25]:
                            sub.sent.pop(kk, None)
                    sub.push({"t": t * 1000, "o": o, "h": h, "l": l, "c": c, "v": v, "symbol": sub.sym, "tf": sub.tf, "q": q})

        list(self._pool().map(work, list(groups.items())))

    def _poll_quotes(self):
        now = time.time()
        with self.lock:
            if self.bg:
                syms = set(self.alarm_syms) if self.alarm_on else set()
            else:
                for s in [s for s, t in self.watch.items() if now - t > WATCH_TTL]:
                    self.watch.pop(s, None)
                syms = set(self.watch) | set(s.sym for s in self.subs) | set(self.alarm_syms)
            qsubs = list(self.qsubs)
        if not syms:
            return
        changed = self._fetch_quotes(sorted(syms)[:MAX_WATCH])
        if changed:
            for qs in qsubs:
                for s in changed:
                    if s in qs.syms:
                        qs.mark(s)


BRIDGE = Bridge()
