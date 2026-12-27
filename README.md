# L2 Emir Defteri Kaydedici

Binance Futures'taki BTCUSDT emir defterini canlı izleyen, bellekte güncel tutan ve her
güncellemeyi diske kaydeden bir Rust programı.

Emir defteri, bekleyen alış ve satış emirlerinin fiyatlara göre listesidir. "L2", bu listenin her
fiyat kademesindeki toplam miktarı gösteren halidir. Borsa defterin tamamını sürekli göndermez;
saniyede yaklaşık 10 kez yalnızca değişen kademeleri gönderir. Tek bir paket kaçarsa eldeki defter
artık yanlıştır ve bunu dışarıdan bakarak anlamak mümkün değildir. Bu projenin çözdüğü sorun budur.

**Eksik veri nasıl ele alınır:** borsanın gönderdiği her paketin bir öncekinin devamı olduğu
denetlenir. Arada eksik varsa motor bunu fark eder, defteri atar ve baştan kurar. Sırası bozulmuş
bir defter hiçbir zaman doğruymuş gibi kaydedilmez. Bağlantının koptuğu süredeki veri ise geri
getirilemez; bu boşluk kayıtlarda açıkça görünür (`resync_epoch` sütunu değişir).

## Neler yapar

- Emir defterini borsayla aynı tutar; paket kaybını, sıra hatasını ve bozuk veriyi yakalar.
- Bağlantı kopunca kendiliğinden yeniden bağlanır, borsanın istek sınırlarına uyar.
- Her güncellemede fiyat farkını, ilk 5 kademedeki alış/satış dengesini ve emir akışını (OFI) hesaplar.
- Sonuçları Parquet dosyalarına yazar. Python, DuckDB veya Polars ile doğrudan okunur.
- Kendi işlem süresini ölçer.
- Kapatılırken eldeki bütün kayıtları diske yazar.

Al-sat yapmaz, hesap veya API anahtarı istemez. Yalnızca herkese açık piyasa verisini okur.

## Çalıştırma

Rust 1.89 veya üzeri gerekir ([kurulum](https://rustup.rs)).

```bash
git clone https://github.com/zanairi/l2-stream.git
cd l2-stream
cargo run --release
```

Durdurmak için `Ctrl+C`. Kayıtlar `data/` klasörüne yazılır. Başka bir klasör için:

```bash
L2_DATA_DIR=/baska/klasor cargo run --release
```

Çalışırken saniyede bir özet, dakikada bir sağlık satırı basar:

```text
[SYNCED] Mid: 49199.95  | Spr: 0.10  | Imb(5): +0.46  | OFI(1s/son): +12.551 / -0.370 | p50/95/99: 83/272/541µs   | Pkt: 976
[HEALTH] uptime_s=360 sessions=1 ... written_rows=3494 sealed_rows=2947 dropped_records=0 ...
```

| Alan | Anlamı |
| :--- | :--- |
| `Mid`, `Spr` | En iyi alış ile satışın ortası ve aralarındaki fark (USDT) |
| `Imb(5)` | İlk 5 kademenin dengesi: `+1` tamamen alış, `-1` tamamen satış ağırlıklı |
| `OFI` | En iyi fiyatlardaki net emir akışı (BTC); artı değer alış baskısı |
| `p50/95/99` | Son 1.000 paketin işlem süresi: yarısı, %95'i ve %99'u bu sürenin altında |
| `Pkt` | Şimdiye kadar ölçülen paket sayısı |
| `written_rows`, `sealed_rows` | Yazıcıya verilen ve diske kalıcı olarak yazılmış satır sayısı |
| `dropped_records` | Diske yetişilemediği için atılan kayıt; her zaman `0` olmalı |

### Docker ile

```bash
docker compose up -d --build
docker compose logs -f
docker compose stop
```

Konteyner root yetkisi olmadan, 1000 numaralı kullanıcıyla çalışır ve `./data` klasörüne yazar.
Kendi kullanıcı numaranız farklıysa (`id -u` ile görülür):

```bash
L2_UID=$(id -u) L2_GID=$(id -g) docker compose up -d --build
```

## Kaydedilen veri

Her paket bir satırdır. Fiyat ve miktarlar yuvarlama hatası olmaması için tam sayı saklanır: fiyatı
100'e, miktarı 1.000'e bölerek gerçek değeri bulursunuz.

| Sütun | Açıklama |
| :--- | :--- |
| `exchange_event_ts_ms` | Borsanın paketi oluşturduğu an (Unix, milisaniye) |
| `local_recv_ts_us` | Paketin bu bilgisayara ulaştığı an (Unix, mikrosaniye) |
| `final_update_id` | Paketin borsadaki son sıra numarası |
| `resync_epoch` | Kesintisiz bir oturumun kimliği; değiştiyse arada kopma olmuştur |
| `best_bid`, `best_ask`, `spread` | En iyi alış, en iyi satış ve farkları (÷100) |
| `imbalance_5` | İlk 5 kademenin dengesi, `-1` ile `+1` arası |
| `ofi` | Bir önceki pakete göre net emir akışı (÷1.000) |
| `internal_latency_us` | Paketin işlenme süresi (mikrosaniye) |
| `bid_p1..5`, `bid_q1..5` | İlk 5 alış kademesinin fiyatı ve miktarı |
| `ask_p1..5`, `ask_q1..5` | İlk 5 satış kademesinin fiyatı ve miktarı |

Dosya adları UTC saatini taşır: `btcusdt_2026-12-27_02.parquet`, aynı saatin devamı `..._part02.parquet`.
Kısa bir koşudan hesaplanan günlük boyut yaklaşık 50 MB'tır.

Python ile okuma:

```python
import polars as pl

df = pl.read_parquet("data/*.parquet").with_columns(
    pl.from_epoch("exchange_event_ts_ms", time_unit="ms").alias("zaman"),
    pl.col("best_bid", "best_ask", "spread") / 100,
    pl.col("bid_q1", "ask_q1", "ofi") / 1000,
)
print(df.select("zaman", "best_bid", "best_ask", "imbalance_5", "ofi"))
```

Dosyaların sağlam olduğunu denetleyen küçük bir araç da vardır:

```bash
cargo run --release --example inspect_parquet
```

## Nasıl çalışır

```mermaid
flowchart LR
    A[Binance<br>canlı akış] --> B[Sıra denetimi]
    S[Binance<br>tam defter] --> B
    B --> C[Bellekteki defter]
    C --> D[Ölçümler]
    D --> E[Kuyruk]
    E --> F[Yazıcı]
    F --> G[(Parquet)]
    B -. hata .-> R[Defteri at,<br>yeniden bağlan]
    R -.-> A
```

1. **Bağlan ve biriktir.** Önce canlı akışa bağlanılır ve gelen paketler biriktirilir. Defterin tam
   hali ancak bundan sonra istenir; ters sırada iki işlem arasında gelen paketler kaybolurdu.
2. **Birleştir.** Tam defterde zaten bulunan eski paketler atılır, kalanlar sırayla uygulanır.
3. **Denetle.** Her pakette sıra numarasının öncekini izlediği ve en iyi alışın en iyi satıştan düşük
   olduğu doğrulanır. Biri bile tutmazsa defter atılır ve 1. adıma dönülür.
4. **Ölç ve kaydet.** Ölçümler hesaplanır, satır bir kuyruğa bırakılır. Diske yazma ayrı bir iş
   parçacığındadır; disk yavaşlasa da canlı akış beklemez.

Öne çıkan tasarım kararları:

- **Fiyatlar ondalıklı değil, tam sayı.** Ondalıklı sayılar `0.1 + 0.2` gibi işlemlerde küçük hatalar
  yapar. Defterde aynı fiyatın iki ayrı kademe gibi görünmesine yol açabilecek bu hata baştan engellenir.
- **Dosyalar 5 dakikada bir kapatılır.** Bir Parquet dosyası kapatılmadan okunamaz. Kısa parçalar,
  ani bir çökmede kaybı en fazla son 5 dakikayla sınırlar.
- **Yarım dosya hiçbir zaman `.parquet` adını almaz.** Dosya `.tmp` adıyla yazılır, diske işlendiği
  kesinleşince yeniden adlandırılır.

## Bir şey ters giderse

| Durum | Motorun davranışı |
| :--- | :--- |
| Paket kaybı, bozuk veri, tutarsız defter | Defteri atar, yeniden bağlanıp baştan kurar |
| Bağlantı kopması | 1, 2, 4 … en fazla 30 saniye arayla yeniden dener |
| Bağlantı açık ama 15 saniye veri yok | Bayat defteri göstermez, yeniden bağlanır |
| Borsa "çok fazla istek" derse (HTTP 429/418) | Borsanın bildirdiği süre kadar bekler (429'da en fazla 5 dakika) |
| `Ctrl+C` veya `docker stop` | Bütün kayıtları diske yazar, `0` koduyla çıkar |
| Disk dolu veya klasöre yazılamıyor | Hatayı yazar, `1` koduyla çıkar; kayıt yapmadan çalışmayı sürdürmez |
| Süreç aniden ölürse | En fazla son 5 dakika kaybolur, kapatılmış dosyalar sağlam kalır |
| Aynı klasörde ikinci motor açılırsa | İkincisi açık bir hata mesajıyla başlamaz |

## Testler

```bash
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

72 otomatik test vardır. Bir bölümü motoru bilgisayarda çalışan sahte bir borsaya bağlar; kopma, bozuk
paket, sessiz bağlantı ve istek sınırı gibi durumları internete çıkmadan dener.

### Canlı karşılaştırma

27 Aralık 2026'da motor 6,5 dakika canlı çalıştırıldı. Aynı anda ayrı bir Python betiği borsanın
gönderdiği ham paketleri kaydetti; sonra iki kayıt karşılaştırıldı.

| Ölçüm | Sonuç |
| :--- | :--- |
| Kaydedilen paket | 3.805 |
| Eksik veya fazla paket | 0 |
| İlk 5 kademe, denge ve OFI (Python'da baştan hesaplanan 3.570 satırla) | 0 fark |
| Yeniden bağlanma / düşen kayıt | 0 / 0 |
| İşlem süresi (p50 / p95 / p99) | 64 / 186 / 409 µs |
| Bellek kullanımı | yaklaşık 13 MB |

Süreler bir dizüstü bilgisayarda (WSL2) ölçülmüştür. Paketin ağda geçirdiği zamanı içermez.

48 saatlik kesintisiz çalışma testi henüz yapılmadı; sonucu buraya eklenecek.

## Proje yapısı

| Dosya | Görevi |
| :--- | :--- |
| `src/main.rs` | Bağlantı, yeniden deneme, kapanış ve ekrana yazma |
| `src/sync.rs` | Tam defter ile canlı akışı birleştirme, sıra denetimi |
| `src/book.rs` | Bellekteki emir defteri |
| `src/parser.rs` | Gelen metni hatasız tam sayıya çevirme |
| `src/metrics.rs` | Denge, emir akışı ve gecikme hesapları |
| `src/storage.rs` | Parquet yazıcısı |
| `src/session_tests.rs` | Sahte borsaya karşı oturum testleri |
| `examples/inspect_parquet.rs` | Kayıt dosyalarını denetleme aracı |

## Bilinen sınırlar

- **Yalnızca BTCUSDT.** Parite ve ondalık basamak sayıları kodda sabittir.
- **Uzak kademeler başta eksik olabilir.** Binance defterin tamamını değil, iki tarafın en yakın
  1.000'er kademesini verir. Daha uzaktakiler ancak değiştikçe öğrenilir. Fiyat kısa sürede çok
  uzaklaşırsa, o bölgede hiç değişmemiş bir kademe defterde eksik kalabilir.
- **Zaman için borsanın saatini kullanın.** Dosyalar bilgisayarın saatine göre bölünür; o saat kaymışsa
  sınırdaki birkaç satır komşu dosyada olabilir. Analizde `exchange_event_ts_ms` esas alınmalıdır.
- **Paket içi hareketler görünmez.** Borsa değişiklikleri 100 milisaniyede bir toplu gönderir.
- **Docker dışında yeniden başlatan yoktur.** Disk hatasında süreç kapanır; Docker onu yeniden başlatır,
  `cargo run` başlatmaz.

## Lisans

[MIT](LICENSE)
