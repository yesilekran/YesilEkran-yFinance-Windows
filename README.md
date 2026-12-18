TradingView alternatifi: Borsa İstanbul için canlı veri, gelişmiş grafikler ve indikatör tarayıcı. BIST hisselerini takip edin, indikatörlerinizi çalıştırın, te

# YeşilEkran-yFinance

Veri çekme kaynağı: yfinance (https://github.com/ranaroussi/yfinance)
Yahoo Finance verileri bu açık kaynak proje esas alınarak çekilmektedir.

**Sorumluluk Reddi:** Bu uygulama yalnızca kişisel kullanım ve eğitim amaçlıdır. Yahoo, kripto borsaları veya Borsa İstanbul ile bir ilişkisi ya da onayı yoktur. Veriler ilgili borsa ve veri sağlayıcılarına aittir; ticari kullanım için izin gerekebilir. Uygulama yatırım tavsiyesi vermez.

- Ücretsiz
- Canlı grafikler  (hacim  verisi dahil)
- Sınırsız indicator
- Sınırsız izleme listesi
- İndicator Taraması tüm zaman dilimlerinde
- Tradingview'e göre 10 kat hızlı arayüz

<img width="1846" height="981" alt="image1" src="https://github.com/user-attachments/assets/2364d37d-8ce5-47c6-a794-1f6db7dbb1cd" />
<img width="1846" height="981" alt="image2" src="https://github.com/user-attachments/assets/ef75d72e-ff3e-4b1c-9186-0cbfd5c03c00" />
<img width="1844" height="979" alt="image3" src="https://github.com/user-attachments/assets/89904d80-a0b1-454e-afc3-7174964ee463" />

Pine Script v6 grafik ve indikatör çalışma ortamı. Yahoo Finance (BIST ve dünya piyasaları)
ile Binance, Coinbase, Bybit ve OKX üzerinden fiyat grafikleri görüntüleyebilir;
Pine Script kodlarını düzenleyip çalıştırabilir ve izleme listelerindeki
sembollerde sinyal taraması yapabilirsiniz.

# Veri kaynakları

Hesap, giriş, API anahtarı veya ek kurulum **gerekmez**; yalnızca internet bağlantısı yeterlidir.
Veri çekme kaynağı: [yfinance](https://github.com/ranaroussi/yfinance). Diğer kaynaklar borsaların genel uç noktalarıdır
(`data_bridge.py`, yalnızca Python standart kütüphanesi):

| Kaynak | Sembol biçimi | Not |
|---|---|---|
| Borsa İstanbul (Yahoo) | `THYAO`, `XU100`, `USDTRY`, `XAUUSD` | **~15 dk gecikmeli** |
| Dünya piyasaları (Yahoo) | `YAHOO:AAPL`, `^GSPC`, `EURUSD=X`, `GC=F` | ön eksiz `AAPL` de olur |
| Binance spot / vadeli | `BINANCE:BTCUSDT`, `BINANCEF:BTCUSDT` | gerçek zamanlı |
| Coinbase | `COINBASE:BTC-USD` | gerçek zamanlı |
| Bybit spot / vadeli | `BYBIT:BTCUSDT`, `BYBITF:BTCUSDT` | gerçek zamanlı |
| OKX spot / vadeli | `OKX:BTC-USDT`, `OKXF:BTC-USDT` | gerçek zamanlı |

İzleme listesinde BIST gruplarının yanında Seçme listeler (dünya endeksleri, ABD/Avrupa/Asya/Hindistan
hisseleri, ETF, forex, emtia, vadeli, tahvil, kripto) ve her kripto borsasının en çok işlem gören 300 çifti bulunur.
Arama kutusu BIST'in yanında Yahoo'yu ve tüm kripto borsalarını da arar. `BTCUSDT` gibi ön eksiz yazılan USDT çiftleri Binance'a gider.

Sınırlar:

- Yahoo gün içi geçmiş derinliği: 1 dk ≈ 29 gün, 5/15/30 dk ≈ 58 gün, 1 saat ≈ 2 yıl; günlük ve üstü tüm geçmiş.
  Kripto borsalarında geçmiş, sola kaydırdıkça borsanın verdiği kadar geriye yüklenir.
- 09:55 açılış eşleşmesi ayrı mum olarak gelmez.
- Canlı akış, 4 saniyede bir yoklama ile sağlanır (WebSocket değil). Kaynaklar çok sık isteği geçici olarak
  yavaşlatabilir; uygulama bu durumda kendiliğinden bekleyip yeniden dener.
- Binance gibi bazı borsalar bazı ülkelerde erişime kapalıdır; bu durumda hata mesajı görünür.
- Türkiye'ye özgü ürünler (gram altın, bilezik, VİOP vadeli kontratları) Yahoo'da yoktur.
- Zaman ekseni her sembol için İstanbul saatindedir.

Kaynaktan çalıştırmak için: `python yesilekran_server.py`. `.exe` üretmek için: `build.bat`
(Python 3.10+ ve `pip install -r requirements.txt` gerekir). Testler: `python tests/test_data_bridge.py`.

## Özellikler

### Grafik ve fiyat verileri

-   **Birden fazla veri kaynağı:**
    -   Yahoo Finance --- BIST ve dünya piyasaları (BIST ~15 dk gecikmeli)
    -   Binance, Coinbase, Bybit, OKX --- kripto spot ve vadeli (gerçek zamanlı)
    -   Binance canlı verisi
    -   Uygulama içi demo verisi
    -   CSV dosyasından geçmiş fiyat verisi
-   **Sembol seçimi:** Sembol girerek ilgili grafiği yükleme.
-   **Zaman dilimleri:** 1, 3, 5, 15 ve 30 dakika; 1, 2 ve 4 saat; 1
    gün, 1 hafta, 1 ay ve 3 ay. Tümü tek menüde toplanır; menüdeki yıldızla
    istediğiniz zaman dilimlerini üst çubuğa favori olarak ekleyebilirsiniz.
-   **Grafik türleri:** Mum, boş mum, OHLC, çizgi ve alan grafiği.
-   **Logaritmik fiyat ölçeği:** Fiyat eksenini logaritmik ölçekte
    görüntüleme.
-   **Grafik gezinme:** Son mumlara gitme, grafikte
    yakınlaştırma/kaydırma ve imleçle kesişim çizgilerini kullanma.
-   **Canlı veri göstergesi:** Veri bağlantısının ve son
    fiyat/değişim bilgisinin görüntülenmesi.
-   **Geçmiş veriyi tamamlama:** Grafikte sola kaydırıldıkça
    daha eski mumların yüklenmesi.

### Pine Script editörü

-   Uygulama içinde kod yazma ve düzenleme alanı.
-   Sözdizimi renklendirmesi ve satır numaraları.
-   Pine Script kodunu grafikte çalıştırma ve indikatör olarak ekleme.
-   Hazır örnek scriptler.
-   Kullanıcı scriptlerini kaydetme, yeniden açma ve silme.
-   `.pine` dosyalarını içe aktarma ve scriptleri `.pine` olarak dışa
    aktarma.
-   `Ctrl + S` ile kaydetme ve `Ctrl + Enter` ile çalıştırma
    kısayolları.
-   Hataların ve çalışma mesajlarının editör altındaki konsolda
    gösterilmesi.
-   Script giriş parametrelerini uygulama üzerinden düzenleme.

> **Pine Script uyumluluğu:** Uygulama kendi içinde Pine Script v6
> sözdizimi ve çalışma zamanı yorumlayıcısı içerir. Desteklenen dil
> yapıları ve grafik fonksiyonları uygulamanın yorumlayıcısıyla
> sınırlıdır; TradingView ile tüm özelliklerde birebir uyumluluk garanti
> edilmez.

### İndikatörler

-   Birden fazla indikatörü aynı grafiğe ekleme.
-   Fiyat grafiği üzerinde (overlay) veya ayrı panelde indikatör
    görüntüleme.
-   İndikatörleri gösterme/gizleme.
-   İndikatör ayarlarını ve giriş değerlerini düzenleme.
-   İndikatörleri grafikten kaldırma.
-   Çizgi, histogram, sütun, alan, işaret ve benzeri desteklenen çizim
    türleri.
-   Yatay çizgiler, dolgular, mum çizimleri, şekiller, etiketler,
    çizgiler, kutular, tablolar ve çoklu çizgiler gibi desteklenen
    grafik nesneleri.
-   Açık ve koyu tema.

### İzleme listesi

-   İzleme listesini açıp kapatma.
-   Paketlenmiş BIST sembol listelerini (BIST 30/50/100, tüm hisseler, endeks, döviz) kullanma.
-   CSV dosyalarının bulunduğu klasörü seçerek klasördeki sembolleri
    izleme listesine alma.
-   BIST 30, BIST 50, BIST 100, tüm hisseler ve endeks grupları.
-   Özel izleme listesi oluşturma, yeniden adlandırma ve silme.
-   Sembol arama.
-   İsme veya fiyat değişimine göre sıralama.
-   Sinyal üreten sembolleri öne çıkaracak şekilde sıralama.
-   İzleme listesini yenileme.
-   Sembol seçerek grafiğini açma.

### Toplu sinyal taraması

-   İzleme listesindeki sembolleri seçilen script ile toplu tarama.
-   Editördeki scripti veya grafiğe eklenmiş bir indikatörü tarama için
    seçme.
-   `alertcondition()` ve `alert()` çağrılarını tarama.
-   Son kaç mumun kontrol edileceğini belirleme.
-   Sinyal veren sembolleri, sinyal başlıklarını, tarihleri, kapanış
    fiyatlarını ve mesajları listeleme.
-   Sinyal üretmeyen sembolleri ve tarama sırasında oluşan hataları
    raporlama.
-   Tarama sonucunu panoya kopyalama veya `.txt` dosyası olarak
    kaydetme.
-   Tarama ilerlemesini ve tamamlanma durumunu görüntüleme.

### Görünüm ve kullanıcı tercihleri

-   Açık/koyu tema arasında geçiş.
-   Grafik, editör ve izleme listesi panellerini açıp kapatma.
-   Editör panelinin genişliğini ayarlama.
-   Sembol, zaman dilimi, grafik türü, tema, veri kaynağı ve çeşitli
    arayüz tercihlerinin tarayıcıda saklanması.

## Veri ve çalışma notları

-   Yahoo veri kaynağı, uygulamanın yerel yardımcı sunucusu üzerinden
    çalışır; giriş gerekmez.
-   Canlı fiyat akışı bağlantısı kesilirse uygulama bağlantıyı
    yeniden kurmayı dener.
-   CSV ile veri yüklemek için uygun biçimde düzenlenmiş geçmiş fiyat
    dosyası seçilmelidir.
-   Demo veri kaynağı, gerçek piyasa verisi yerine örnek grafik verisi
    üretir.
-   Toplu tarama, seçilen scriptte `alertcondition()` veya `alert()`
    çağrısı bulunmasını gerektirir.

## Kısayollar

  Kısayol                     İşlev
  --------------------------- ---------------------------------
  `Ctrl + S`                  Scripti kaydet
  `Ctrl + Enter`              Scripti çalıştır
  `Enter` (sembol alanında)   Grafiği yükle
  `Esc`                       Açık iletişim penceresini kapat

------------------------------------------------------------------------
