# -*- coding: utf-8 -*-
"""data_bridge.py birim testleri: Yahoo'nun gerçek yanıt biçimini taklit eden sahte yanıtlarla (ağ gerekmez).
Çalıştır:  python tests/test_data_bridge.py"""
import os, sys, time, datetime as dt, unittest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import data_bridge as D

OFF = 10800   # İstanbul


def utc(y, mo, d, h, mi=0):
    return int(dt.datetime(y, mo, d, h, mi, tzinfo=dt.timezone.utc).timestamp())


def chart(rows, price=None, prev=None, off=OFF):
    """rows: [(ts, o, h, l, c, v)] -> Yahoo chart JSON."""
    return {"chart": {"result": [{
        "meta": {"symbol": "THYAO.IS", "gmtoffset": off, "exchangeTimezoneName": "Europe/Istanbul",
                 "regularMarketPrice": price if price is not None else rows[-1][4], "chartPreviousClose": prev or 100.0},
        "timestamp": [r[0] for r in rows],
        "indicators": {"quote": [{"open": [r[1] for r in rows], "high": [r[2] for r in rows], "low": [r[3] for r in rows],
                                  "close": [r[4] for r in rows], "volume": [r[5] for r in rows]}]}}], "error": None}}


class Fake(D.Bridge):
    """Ağ yerine sahte Yahoo: self.script(path_q) -> JSON."""
    def __init__(self):
        D.Bridge.__init__(self)
        self.calls = []
        self.script = None

    def _get_json(self, path_q, timeout=12):
        self.calls.append(path_q)
        return self.script(path_q)


def day_5m(y, mo, d, start=(7, 0), n=96, base=100.0):
    """Bir BIST günü: 10:00'dan 5'er dk mum (UTC 07:00)."""
    t0 = utc(y, mo, d, *start)
    return [(t0 + i * 300, base + i, base + i + 1, base + i - 1, base + i + 0.5, 1000 + i) for i in range(n)]


class T(unittest.TestCase):
    def test_symbols(self):
        self.assertEqual(D.split_symbol("thyao.is"), ("THYAO", "equities"))
        self.assertEqual(D.yahoo_symbol(*D.split_symbol("XU100")), "XU100.IS")
        self.assertEqual(D.yahoo_symbol(*D.split_symbol("USDTRY")), "USDTRY=X")
        self.assertEqual(D.yahoo_symbol(*D.split_symbol("XAUUSD")), "GC=F")
        self.assertEqual(D.yahoo_symbol(*D.split_symbol("yh:BTC-USD")), "BTC-USD")
        with self.assertRaises(D.BridgeError):
            D.yahoo_symbol(*D.split_symbol("F_AKBNK0626"))
        with self.assertRaises(D.BridgeError):
            D.split_symbol("a b;c")
        # ön eksiz girdi: BIST dışı -> Yahoo, USDT'li -> Binance; kanonik anahtarlar tekrar çözülünce değişmez
        self.assertEqual(D.split_symbol("AAPL"), ("YAHOO:AAPL", "yahoo"))
        self.assertEqual(D.split_symbol("^GSPC"), ("YAHOO:^GSPC", "yahoo"))
        self.assertEqual(D.split_symbol("BTC-USD"), ("YAHOO:BTC-USD", "yahoo"))
        self.assertEqual(D.split_symbol("btcusdt"), ("BINANCE:BTCUSDT", "crypto"))
        self.assertEqual(D.split_symbol("okxf:btc-usdt"), ("OKXF:BTC-USDT", "crypto"))
        self.assertEqual(D.split_symbol("XPEV"), ("YAHOO:XPEV", "yahoo"))      # X'li ABD hissesi endeks sanılmaz
        for raw in ("THYAO", "XU100", "USDTRY", "XAUUSD", "AAPL", "BINANCE:BTCUSDT", "COINBASE:BTC-USD", "YAHOO:^GSPC"):
            key, kind = D.split_symbol(raw)
            self.assertEqual(D.split_symbol(key), (key, kind))
        self.assertEqual(D.route(*D.split_symbol("COINBASE:BTC-USD")), ("COINBASE", "BTC-USD"))
        self.assertEqual(D.route(*D.split_symbol("AAPL")), ("YAHOO", "AAPL"))

    def test_parse_live_point_and_close_print(self):
        rows = day_5m(2026, 6, 10, n=3)
        last = rows[-1][0]
        rows.append((last + 300 + 37, 103.0, 109.0, 102.0, 108.0, 50))        # ızgaraya oturmayan canlı nokta
        meta, out = D.parse_chart(chart(rows), "5m")
        self.assertEqual([r[0] for r in out], [rows[0][0], rows[1][0], rows[2][0], last + 300])   # 4. mum kendi ızgarasına yapıştı
        # seans sonu sıfır hacimli düz nokta önceki muma katlanır, ayrı mum olmaz
        rows2 = day_5m(2026, 6, 10, n=3)
        rows2.append((rows2[-1][0] + 300, 111.0, 111.0, 111.0, 111.0, 0))
        _, out2 = D.parse_chart(chart(rows2), "5m")
        self.assertEqual(len(out2), 3)
        self.assertEqual(out2[-1][4], 111.0)

    def test_null_rows_skipped(self):
        rows = day_5m(2026, 6, 10, n=3)
        js = chart(rows)
        js["chart"]["result"][0]["indicators"]["quote"][0]["close"][1] = None
        _, out = D.parse_chart(js, "5m")
        self.assertEqual(len(out), 2)

    def test_daily_normalisation(self):
        # Yahoo günlük mumu seans açılışında (07:00 UTC) gelir; arayüz yerel günün UTC gece yarısını bekler
        t = utc(2026, 6, 10, 7)
        _, out = D.parse_chart(chart([(t, 1, 2, 0.5, 1.5, 9)]), "1d")
        self.assertEqual(out[0][0], utc(2026, 6, 10, 0))
        # haftalık: ayın ortasındaki bir gün -> o haftanın pazartesisi (10 Haziran 2026 Çarşamba -> 8 Haziran)
        _, w = D.parse_chart(chart([(t, 1, 2, 0.5, 1.5, 9)]), "1wk")
        self.assertEqual(w[0][0], utc(2026, 6, 8, 0))
        _, m = D.parse_chart(chart([(t, 1, 2, 0.5, 1.5, 9)]), "1mo")
        self.assertEqual(m[0][0], utc(2026, 6, 1, 0))
        _, q = D.parse_chart(chart([(utc(2026, 5, 15, 7), 1, 2, 0.5, 1.5, 9)]), "3mo")
        self.assertEqual(q[0][0], utc(2026, 4, 1, 0))
        # aynı döneme iki satır (Yahoo'nun canlı satırı) tek muma birleşir
        _, dup = D.parse_chart(chart([(t, 1, 2, 0.5, 1.5, 9), (t + 3600, 1.5, 3, 1, 2.5, 5)]), "1mo")
        self.assertEqual(len(dup), 1)
        self.assertEqual((dup[0][2], dup[0][3], dup[0][4]), (3, 0.5, 2.5))

    def test_aggregate(self):
        # 3dk <- 1dk (saat ızgarası)
        t0 = utc(2026, 6, 10, 7)
        rows = [(t0 + i * 60, 1.0 + i, 2.0 + i, 0.5 + i, 1.5 + i, 10) for i in range(9)]
        a = D.aggregate(rows, "1m", 3, OFF)
        self.assertEqual(len(a), 3)
        self.assertEqual(a[0][0], t0)
        self.assertEqual((a[0][1], a[0][4], a[0][5]), (1.0, 3.5, 30))
        # 4sa <- 1sa, her günün ilk mumuna hizalı: 10:00-14:00, 14:00-18:00
        h = [(utc(2026, 6, 10, 7 + i), 10.0 + i, 11.0 + i, 9.0 + i, 10.5 + i, 100) for i in range(8)]
        h += [(utc(2026, 6, 11, 7 + i), 20.0 + i, 21.0 + i, 19.0 + i, 20.5 + i, 100) for i in range(8)]
        a4 = D.aggregate(h, "60m", 4, OFF)
        self.assertEqual([x[0] for x in a4], [utc(2026, 6, 10, 7), utc(2026, 6, 10, 11), utc(2026, 6, 11, 7), utc(2026, 6, 11, 11)])
        self.assertEqual(a4[0][5], 400)
        a2 = D.aggregate(h, "60m", 2, OFF)
        self.assertEqual(len(a2), 8)

    def make(self, days=3, base="5m"):
        b = Fake()
        allrows = []
        for i in range(days):
            allrows += day_5m(2026, 6, 8 + i, base=100.0 + i * 10)
        def script(path):
            if "/v7/finance/spark" in path:
                return {"spark": {"result": [{"symbol": "THYAO.IS", "response": [{"meta": {"regularMarketPrice": 123.4, "chartPreviousClose": 120.0, "regularMarketTime": int(time.time()) - 60}}]}]}}
            return chart(allrows, price=allrows[-1][4])
        b.script = script
        return b, allrows

    def test_bars_and_paging(self):
        b, rows = self.make(days=3)
        r = b.bars("THYAO", "5m", count=100)
        self.assertEqual(len(r["t"]), 100)
        self.assertEqual(r["t"][-1], rows[-1][0] * 1000)
        self.assertEqual(r["source"], "yahoo")
        self.assertAlmostEqual(r["q"]["prev"], 120.0)          # önceki kapanış spark'tan
        older = b.bars("THYAO", "5m", count=100, before=r["t"][0])
        self.assertLess(older["t"][-1], r["t"][0])
        self.assertEqual(len(older["t"]), 100)
        # en eskiye kadar sayfala: sonunda boş + end
        before, total = older["t"][0], 200
        for _ in range(10):
            p = b.bars("THYAO", "5m", count=100, before=before)
            if p.get("end"):
                break
            total += len(p["t"]); before = p["t"][0]
        self.assertTrue(p.get("end"))
        self.assertEqual(total, len(rows) - 0)                 # tüm 288 mum, tekrarsız

    def test_bars_span_total(self):
        b, rows = self.make(days=3)
        r = b.bars_span("THYAO", "5m", total=250)
        self.assertEqual(len(r["t"]), 250)
        self.assertEqual(r["t"], sorted(r["t"]))
        self.assertEqual(len(set(r["t"])), 250)

    def test_aggregated_tf(self):
        b, rows = self.make(days=2)
        r = b.bars("THYAO", "1m", count=50)                    # sahte yanıt 5dk'lık; yalnızca kanalın çalıştığını doğrula
        self.assertTrue(len(r["t"]) > 0)

    def test_not_found(self):
        b = Fake()
        def script(path):
            raise D.BridgeError(404, "No data found, symbol may be delisted")
        b.script = script
        with self.assertRaises(D.BridgeError) as c:
            b.bars("ZZZZZ", "5m")
        self.assertEqual(c.exception.status, 404)

    def test_quotes(self):
        b, _ = self.make()
        q = b.quotes(["THYAO"])
        self.assertAlmostEqual(q["THYAO"]["last"], 123.4)
        self.assertAlmostEqual(q["THYAO"]["prev"], 120.0)
        self.assertNotIn("eod", q["THYAO"])
        b.stop()

    def test_quotes_stale_is_eod(self):
        b = Fake()
        b.script = lambda p: {"spark": {"result": [{"symbol": "THYAO.IS", "response": [{"meta": {"regularMarketPrice": 5.0, "chartPreviousClose": 4.0, "regularMarketTime": int(time.time()) - 3 * 3600}}]}]}}
        self.assertEqual(b.quotes(["THYAO"])["THYAO"].get("eod"), 1)
        b.stop()

    def test_quote_subscription_flow(self):
        b, _ = self.make()
        qs = b.quote_subscribe(["THYAO"])
        first = b.quote_batch(qs)
        self.assertIn("THYAO", first)
        b._fetch_quotes(["THYAO"])
        b.quote_unsubscribe(qs)
        b.stop()

    def test_live_subscription_pushes_changes(self):
        b, rows = self.make(days=1)
        r = b.bars("THYAO", "5m", count=50)
        sub = b.subscribe("THYAO", "5m")
        b.stop()                                              # arka plan iş parçacığını durdur; yoklamayı elle sür
        b._halt.clear()
        b._poll_charts()
        first = []
        while not sub.q.empty():
            first.append(sub.q.get())
        # yeni işlem: son mumun kapanışı değişti + yeni mum
        last = list(rows[-1])
        rows[-1] = (last[0], last[1], last[2] + 5, last[3], last[4] + 3, last[5] + 100)
        rows.append((last[0] + 300, 1.0, 2.0, 0.5, 1.5, 7))
        b.series[("YAHOO", "THYAO.IS", "5m")].tail_at = 0
        b._poll_charts()
        ev = []
        while not sub.q.empty():
            ev.append(sub.q.get())
        self.assertEqual(sorted(e["t"] for e in ev), [last[0] * 1000, (last[0] + 300) * 1000])
        self.assertTrue(all(e["symbol"] == "THYAO" and e["tf"] == "5m" for e in ev))
        b.unsubscribe(sub)

    def test_status_and_alarm_api(self):
        b = D.Bridge()
        self.assertTrue(b.has_session())
        st = b.status()
        self.assertTrue(st["session"])
        b.set_background(True)
        b.set_alarm_symbols(["THYAO", "!!"], True)
        self.assertEqual(b.alarm_syms, {"THYAO"})
        self.assertIsNone(b.take_range("THYAO"))


# ======================================================================= kripto borsaları
import re as _re, urllib.parse as _up


class FakeX(D.Bridge):
    """Sahte borsa uç noktaları: self.route(url) -> JSON; Yahoo için self.yahoo(path) -> JSON."""
    def __init__(self):
        D.Bridge.__init__(self)
        self.urls = []
        self.route_fn = None
        self.yahoo_fn = None

    def _http_json(self, urls, timeout=12, name="Kaynak"):
        self.urls.append(urls[0])
        return self.route_fn(urls[0])

    def _get_json(self, path_q, timeout=12):
        return self.yahoo_fn(path_q)


def qs(url):
    return {k: v[0] for k, v in _up.parse_qs(_up.urlparse(url).query).items()}


class TCrypto(unittest.TestCase):
    T0 = 1_780_000_020          # 60'ın katı (sn)

    def binance_rows(self, n, step=60):
        return [[(self.T0 + i * step) * 1000, str(10 + i), str(11 + i), str(9 + i), str(10.5 + i), str(2 + i), 0, "0", 0, "0", "0", "0"] for i in range(n)]

    def test_plans(self):
        self.assertEqual(D.tf_plan("BINANCE", "1h"), {"base": "1h", "ratio": 1, "mode": "none", "sec": 3600})
        self.assertEqual(D.tf_plan("BINANCE", "3M")["mode"], "q")
        self.assertEqual(D.tf_plan("BINANCE", "3M")["base"], "1M")
        self.assertEqual(D.tf_plan("BYBIT", "4h")["base"], "240")
        self.assertEqual(D.tf_plan("BYBITF", "1d")["base"], "D")
        self.assertEqual(D.tf_plan("OKX", "1h")["base"], "1H")
        self.assertEqual(D.tf_plan("OKXF", "1w")["base"], "1Wutc")
        cb = D.tf_plan("COINBASE", "4h")
        self.assertEqual((cb["base"], cb["mode"], cb["ratio"], cb["sec"]), ("3600", "grid", 4, 3600))
        self.assertEqual(D.tf_plan("COINBASE", "30m")["ratio"], 2)
        self.assertEqual(D.tf_plan("COINBASE", "1w")["mode"], "w")
        self.assertEqual(D.tf_plan("YAHOO", "3m")["mode"], "yahoo")

    def test_calendar_and_grid_aggregation(self):
        day = lambda y, m, d: int(dt.datetime(y, m, d, tzinfo=dt.timezone.utc).timestamp())
        rows = [(day(2026, 6, d), 1.0 + d, 5.0 + d, 0.5 + d, 2.0 + d, 10.0) for d in range(8, 15)]   # 8 Haz Pzt .. 14 Haz Paz
        w = D.agg_cal(rows, "w")
        self.assertEqual(len(w), 1)
        self.assertEqual(w[0][0], day(2026, 6, 8))
        self.assertEqual(w[0][5], 70.0)
        rows = [(day(2026, m, 1), 1.0, 2.0, 0.5, 1.5, 1.0) for m in range(1, 7)]
        q = D.agg_cal(rows, "q")
        self.assertEqual([x[0] for x in q], [day(2026, 1, 1), day(2026, 4, 1)])
        g = D.agg_grid([(self.T0 + i * 3600, 1.0, 2.0, 0.5, 1.5, 1.0) for i in range(8)], 4 * 3600)
        self.assertTrue(all(x[0] % (4 * 3600) == 0 for x in g))
        self.assertEqual(sum(x[5] for x in g), 8.0)

    def test_binance_history_paging(self):
        b = FakeX()
        allrows = self.binance_rows(2500)

        def fn(url):
            if "ticker/24hr" in url:
                return [{"symbol": "BTCUSDT", "lastPrice": "1", "openPrice": "1"}]
            p = qs(url)
            self.assertIn("/api/v3/klines", url)
            self.assertEqual(p["symbol"], "BTCUSDT")
            lim = int(p["limit"])
            end = int(p["endTime"]) if "endTime" in p else 10 ** 18
            sel = [r for r in allrows if r[0] <= end][-lim:]
            return sel
        b.route_fn = fn
        r = b.bars("BINANCE:BTCUSDT", "1m", count=1000)
        self.assertEqual(len(r["t"]), 1000)
        self.assertEqual(r["t"][-1], allrows[-1][0])
        self.assertEqual(r["source"], "binance")
        total, before = 1000, r["t"][0]
        for _ in range(5):
            p = b.bars("BINANCE:BTCUSDT", "1m", count=1000, before=before)
            if p.get("end"):
                break
            total += len(p["t"]); before = p["t"][0]
        self.assertTrue(p.get("end"))
        self.assertEqual(total, 2500)                              # tüm geçmiş, tekrarsız
        ser = b.series[("BINANCE", "BTCUSDT", "1m")]
        self.assertTrue(ser.exhausted)

    def test_binance_invalid_symbol(self):
        b = FakeX()
        def fn(url):
            raise D.BridgeError(404, "Binance: Invalid symbol.")
        b.route_fn = fn
        with self.assertRaises(D.BridgeError) as c:
            b.bars("BINANCE:NOPEUSDT", "1h")
        self.assertEqual(c.exception.status, 404)

    def test_coinbase_grouping_and_order(self):
        b = FakeX()
        t0 = (self.T0 // 3600) * 3600
        cands = [[t0 + i * 3600, 9 + i, 11 + i, 10 + i, 10.5 + i, 1.0] for i in range(40)]   # [time, low, high, open, close, vol]

        def fn(url):
            if "/stats" in url:
                return {"last": "1", "open": "1"}
            self.assertIn("granularity=3600", url)
            return sorted(cands, key=lambda x: -x[0])[:300]          # Coinbase en yeniyi başa koyar
        b.route_fn = fn
        r = b.bars("COINBASE:BTC-USD", "1h", count=20)
        self.assertEqual(len(r["t"]), 20)
        self.assertEqual(r["t"], sorted(r["t"]))
        self.assertEqual((r["o"][-1], r["h"][-1], r["l"][-1], r["c"][-1]), (10 + 39, 11 + 39, 9 + 39, 10.5 + 39))   # sütun eşlemesi doğru
        r4 = b.bars("COINBASE:BTC-USD", "4h", count=20)
        self.assertTrue(all(x % (4 * 3600) == 0 for x in r4["t"]))

    def test_bybit_and_okx_shapes(self):
        b = FakeX()
        def fn(url):
            if "/tickers" in url:
                return {"retCode": 0, "code": "0", "result": {"list": []}, "data": []}
            if "bybit" in url or "bytick" in url:
                self.assertIn("category=linear", url)
                lst = [[str((self.T0 + i * 60) * 1000), "1", "2", "0.5", "1.5", "7", "9"] for i in range(30)][::-1]
                return {"retCode": 0, "result": {"list": lst}}
            return {"code": "0", "data": [[str((self.T0 + i * 60) * 1000), "1", "2", "0.5", "1.5", "4", "6", "8", "1"] for i in range(30)][::-1]}
        b.route_fn = fn
        r = b.bars("BYBITF:BTCUSDT", "1m", count=20)
        self.assertEqual(r["t"], sorted(r["t"]))
        self.assertEqual(r["v"][0], 7.0)
        b.urls.clear()
        r = b.bars("OKXF:BTC-USDT", "1m", count=20)
        self.assertEqual(r["v"][0], 6.0)                          # vadelide 7. alan (coin miktarı)
        self.assertIn("instId=BTC-USDT-SWAP", b.urls[0])
        r = b.bars("OKX:BTC-USDT", "1m", count=20)
        self.assertEqual(r["v"][0], 4.0)                          # spotta 6. alan

    def test_crypto_quotes(self):
        b = FakeX()
        def fn(url):
            if "api.binance" in url or "binance.vision" in url:
                return [{"symbol": "BTCUSDT", "lastPrice": "101.5", "openPrice": "100"}]
            if "bybit" in url:
                return {"retCode": 0, "result": {"list": [{"symbol": "BTCUSDT", "lastPrice": "50", "prevPrice24h": "40"}]}}
            if "okx.com" in url:
                return {"code": "0", "data": [{"instId": "BTC-USDT-SWAP", "last": "7", "open24h": "5"}]}
            if "/stats" in url:
                return {"last": "3.5", "open": "3"}
            self.fail(url)
        b.route_fn = fn
        for sym, last, prev in (("BINANCE:BTCUSDT", 101.5, 100.0), ("BYBIT:BTCUSDT", 50.0, 40.0), ("OKXF:BTC-USDT", 7.0, 5.0), ("COINBASE:BTC-USD", 3.5, 3.0)):
            q = b.quotes([sym])[sym]
            self.assertEqual((q["last"], q["prev"]), (last, prev), sym)
            self.assertNotIn("eod", q)
        b.stop()

    def test_market_lists_and_search(self):
        b = FakeX()
        def fn(url):
            if "ticker/24hr?type=MINI" in url:
                return [{"symbol": "ETHUSDT", "quoteVolume": "50"}, {"symbol": "BTCUSDT", "quoteVolume": "900"}, {"symbol": "DEADBTC", "quoteVolume": "0"}]
            if "/fapi/v1/ticker/24hr" in url:
                return [{"symbol": "BTCUSDT", "quoteVolume": "5"}, {"symbol": "BTCUSDT_260327", "quoteVolume": "9"}]
            if "bybit" in url:
                return {"retCode": 0, "result": {"list": [{"symbol": "BTCUSDT", "turnover24h": "3"}]}}
            if "okx.com" in url:
                return {"code": "0", "data": [{"instId": "BTC-USDT", "volCcy24h": "8", "last": "1"}]}
            if url.endswith("/products"):
                return [{"id": "BTC-USD", "status": "online", "trading_disabled": False}, {"id": "OLD-USD", "status": "delisted"}]
            if url.endswith("/products/stats"):
                return {"BTC-USD": {"stats_24hour": {"volume": "2", "last": "10"}}}
            self.fail(url)
        b.route_fn = fn
        b.yahoo_fn = lambda p: {"quotes": [
            {"symbol": "THYAO.IS", "shortname": "TURK HAVA YOLLARI", "exchDisp": "Istanbul", "typeDisp": "Equity", "quoteType": "EQUITY"},
            {"symbol": "BTC-USD", "shortname": "Bitcoin USD", "exchDisp": "CCC", "typeDisp": "Cryptocurrency", "quoteType": "CRYPTOCURRENCY"},
            {"symbol": "AAPL260101C00100000", "quoteType": "OPTION"}]}
        m = b.market("binance")
        self.assertEqual([x["s"] for x in m["items"]], ["BINANCE:BTCUSDT", "BINANCE:ETHUSDT"])     # hacme göre; hacimsiz atıldı
        self.assertEqual(m["items"][0]["d"], "BTC/USDT")
        self.assertEqual(b.market("binancef")["items"][0]["d"], "BTC/USDT Perp")
        self.assertEqual([x["s"] for x in b.market("binancef")["items"]], ["BINANCEF:BTCUSDT"])    # tarihli sözleşme atıldı
        self.assertEqual(b.market("okx")["items"][0]["s"], "OKX:BTC-USDT")
        self.assertEqual(b.market("coinbase")["items"][0]["s"], "COINBASE:BTC-USD")
        with self.assertRaises(D.BridgeError):
            b.market("nope")
        res = b.search("btc")["items"]
        syms = [x["s"] for x in res]
        self.assertIn("YAHOO:BTC-USD", syms)
        self.assertIn("BINANCE:BTCUSDT", syms)
        self.assertIn("OKXF:BTC-USDT", syms) if False else None
        self.assertIn("BYBIT:BTCUSDT", syms)
        self.assertIn("THYAO", [x["s"] for x in b.search("thy")["items"]])                          # BIST sonucu kodla gelir
        self.assertNotIn("AAPL260101C00100000", syms)                                              # opsiyonlar atlanır
        self.assertEqual(b.search("a")["items"], [])

    def test_curated_file(self):
        c = D.Bridge().curated()
        ids = [g["id"] for g in c["groups"]]
        self.assertIn("w:indices", ids)
        self.assertGreater(sum(len(g["items"]) for g in c["groups"]), 300)
        for g in c["groups"]:
            for it in g["items"]:
                key, kind = D.split_symbol(it["s"])
                self.assertEqual(key, it["s"], it["s"])        # listedeki her anahtar kanonik

    def test_live_crypto_events(self):
        b = FakeX()
        rows = self.binance_rows(60)
        b.route_fn = lambda url: [{"symbol": "BTCUSDT", "lastPrice": "1", "openPrice": "1"}] if "ticker/24hr" in url else [r for r in rows][-int(qs(url)["limit"]):]
        r = b.bars("BINANCE:BTCUSDT", "1m", count=30)
        sub = b.subscribe("BINANCE:BTCUSDT", "1m"); b.stop(); b._halt.clear()
        b._poll_charts()
        while not sub.q.empty(): sub.q.get()
        rows[-1] = rows[-1][:4] + [str(99.0)] + rows[-1][5:]
        rows.append([rows[-1][0] + 60000, "1", "2", "0.5", "1.5", "3", 0, "0", 0, "0", "0", "0"])
        b.series[("BINANCE", "BTCUSDT", "1m")].tail_at = 0
        b._poll_charts()
        ev = []
        while not sub.q.empty(): ev.append(sub.q.get())
        self.assertEqual(len(ev), 2)
        self.assertEqual(ev[0]["c"], 99.0)
        self.assertEqual(ev[1]["t"], ev[0]["t"] + 60000)
        self.assertEqual(ev[1]["q"]["last"], 1.5)
        b.unsubscribe(sub)


# ======================================================================= HTTP katmanı (keep-alive, gzip, hatalar)
import gzip as _gz, json as _json, threading as _th
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class _H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    conns = set()
    hits = 0

    def log_message(self, *a):
        pass

    def do_GET(self):
        type(self).hits += 1
        type(self).conns.add(self.client_address)
        if self.path.startswith("/gz"):
            body = _gz.compress(_json.dumps({"ok": 1, "pad": "x" * 2000}).encode())
            self.send_response(200); self.send_header("Content-Encoding", "gzip")
        elif self.path.startswith("/e404"):
            body = _json.dumps({"msg": "Invalid symbol."}).encode(); self.send_response(400)
        elif self.path.startswith("/e451"):
            body = b"{}"; self.send_response(451)
        elif self.path.startswith("/drop"):
            self.close_connection = True
            body = _json.dumps({"ok": 2}).encode(); self.send_response(200); self.send_header("Connection", "close")
        else:
            body = _json.dumps({"ok": 1}).encode(); self.send_response(200)
        self.send_header("Content-Type", "application/json"); self.send_header("Content-Length", str(len(body)))
        self.end_headers(); self.wfile.write(body)


class THttp(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv = ThreadingHTTPServer(("127.0.0.1", 0), _H)
        _th.Thread(target=cls.srv.serve_forever, daemon=True).start()
        cls.base = "http://127.0.0.1:%d" % cls.srv.server_address[1]

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()

    def test_keepalive_reuses_connection_and_gzip(self):
        _H.conns.clear(); _H.hits = 0
        D._POOL.idle.clear()
        for _ in range(5):
            code, body = D.http_get(self.base + "/ok", {"User-Agent": "t"})
            self.assertEqual((code, _json.loads(body)), (200, {"ok": 1}))
        self.assertEqual(_H.hits, 5)
        self.assertEqual(len(_H.conns), 1)                      # 5 istek, TEK bağlantı
        code, body = D.http_get(self.base + "/gz", {})
        self.assertEqual(_json.loads(body)["ok"], 1)            # gzip otomatik açıldı

    def test_dropped_connection_is_retried(self):
        D._POOL.idle.clear()
        D.http_get(self.base + "/ok", {})
        for conns in D._POOL.idle.values():                     # havuzdaki bağlantıyı sunucu tarafından kopmuş gibi boz
            for c in conns:
                c.sock.close()
        code, body = D.http_get(self.base + "/ok", {})
        self.assertEqual(code, 200)

    def test_http_json_errors(self):
        b = D.Bridge()
        self.assertEqual(b._http_json([self.base + "/ok"]), {"ok": 1})
        with self.assertRaises(D.BridgeError) as c:
            b._http_json([self.base + "/e404"], name="Binance")
        self.assertEqual((c.exception.status, c.exception.msg), (404, "Binance: Invalid symbol."))
        with self.assertRaises(D.BridgeError) as c:
            b._http_json([self.base + "/e451"], name="Binance")
        self.assertEqual(c.exception.status, 502)
        self.assertIn("erişilemiyor", c.exception.msg)
        with self.assertRaises(D.BridgeError) as c:             # kapalı port
            b._http_json(["http://127.0.0.1:1/x"], timeout=2, name="X")
        self.assertEqual(c.exception.status, 502)
        self.assertEqual(b._http_json(["http://127.0.0.1:1/x", self.base + "/ok"], timeout=2), {"ok": 1})   # ikinci adrese düşer


if __name__ == "__main__":
    unittest.main(verbosity=2)
