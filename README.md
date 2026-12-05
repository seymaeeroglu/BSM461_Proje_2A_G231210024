# BSM461 Proje · Şube 2A · Grup G231210024 · IoT sensör hattı

**Ders:** BSM 461 Büyük Veriye Giriş (Sakarya Üniversitesi, 2026-27 Güz)
**Şablon:** 3 · IoT sensör (`--sablon iot`) · **Grup kodu:** `G231210024`

| Üye | Öğrenci no |
|---|---|
| Şeyma Eroğlu | G231210062 |
| Hasan Ali Polat | G231210024 |
| Müberra Akpınar | B231210086 |

Bu depo, dersin başlangıç kitinden (https://github.com/sumeyyekaynak/bsm461-proje-kit) türetildi.
Kitin kendi kurulum notları ve "sık karşılaşılan sorunlar" tablosu [`KIT-README.md`](KIT-README.md) dosyasındadır.

```
üretici ──► Kafka (sensorler, 3 bölüm) ──► Spark Structured Streaming (is/akis_iot.py) ──► MongoDB (iot.pencereler, iot.alarm_gunlugu) ──► pano
   │
   └──► S3 ham JSON (s3://ham/iot/) ──► Spark toplu (is/toplu_iot.py) ──► Parquet (s3://islenmis/iot/) + Delta (s3://tablolar/iot)
```

---

## 1. Gereksinimler

- Docker Desktop (macOS / Windows) ya da Docker Engine + Compose (Linux)
- Docker'a en az **5 GB**, MongoDB ile birlikte **7 GB** bellek (Docker Desktop → Settings → Resources → Memory)
- 20 GB boş disk; ilk kurulumda internet (imajlar ~3 GB, Spark kütüphaneleri ~300 MB)
- Komutlar macOS / Linux terminali içindir. Windows'ta WSL ya da Git Bash kullanın (`.sh` dosyaları PowerShell'de çalışmaz).

Bütün komutlar **deponun ana klasöründe** çalıştırılır.

---

## 2. Sıfırdan kurulum

```bash
git clone https://github.com/seymaeeroglu/BSM461_Proje_2A_G231210024.git
cd BSM461_Proje_2A_G231210024

# Çekirdek: Kafka, S3, Spark, araçlar (ilk seferde imajlar indirilir ve araclar imajı derlenir: 5–15 dk)
docker compose up -d

# Servis deposu: MongoDB (akış hattı sonuçlarını buraya yazar)
docker compose --profile servis up -d

# Doğrulama (ilk seferde Spark kütüphaneleri indirilir: 1–7 dk)
./dogrula.sh --tam
```

Beklenen: çekirdek satırlarında ve Spark satırlarında yalnızca ✅ (açılmayan Elasticsearch için ➖ normaldir).
Spark kısmı ilk seferde kütüphane indirirken yarıda kalırsa `./dogrula.sh --tam` komutunu bir kez daha çalıştırın.
Bizim çıktımızın ekran görüntüsü: `kanit/ortam.png`.

> **Daha önce kurulmuş bir kit varsa** ve tamamen temiz başlamak istiyorsanız (BÜTÜN veriyi siler):
> `docker compose --profile arama --profile pano --profile servis down -v`

---

## 3. Senaryo kartı ve veri

```bash
# Senaryo kartı (kanit/senaryo.txt ile aynı çıkar)
docker compose exec araclar python araclar/senaryo.py --grup G231210024 --sablon iot

# Toplu veri: 14 günlük, 2.000.000 olay → s3://ham/iot/ (~1 dk)
docker compose exec araclar python araclar/uretici.py --grup G231210024 --sablon iot --toplu 2000000 --gun 14

# Veri tanıma: kirli kayıt, tekrar, çarpıklık, arızalı sensör grubu (DuckDB, ~1 dk)
docker compose exec araclar python analiz/veriye_bak.py
```

Ham veri depoya konmadı; yukarıdaki komut aynı grup koduyla aynı veriyi üretir.
**Not:** üretici, çalıştırıldığı günden **geriye doğru** 14 gün üretir. Başka bir gün çalıştırıldığında
tarihler kayar ve tekrar/kirli kayıt sayıları birkaç kayıt değişebilir (ör. 4.032 yerine 4.093 tekrar).
Rapordaki sayılar 4 Aralık 2026 çalıştırmasındandır (`kanit/toplu_uretim.txt`, `kanit/veri_tanima.txt`).

---

## 4. Toplu hat (Z2, Z4, Z5, Z7, Z10)

```bash
# Temizleme → tekrar ayıklama → karantina → sensör tablosuyla join → Parquet (tarih bölümlü) → Delta → analiz + explain (~2 dk)
docker compose exec spark spark-submit --driver-memory 2g is/toplu_iot.py
```

Son satır `denetim: ham = tekrar + karantina + temiz → TUTARLI ✅` olmalı.

```bash
# Ölçümler: Z1 ölçek, Z2 JSON/Parquet ve kodekler, Z3 bölüm anahtarı, Z4 dosya düzeni, Z5 join kararı (~2 dk)
#   --ui-bekleme: iş bitince hemen kapanır. Bu bayrak olmadan çalıştırılırsa iş sonunda Spark UI
#   (http://localhost:4040) açık bekler; ekran görüntüsü alındıktan sonra Ctrl+C ile kapatılır.
docker compose exec spark spark-submit is/olcumler.py --ui-bekleme

# Z7 atomik yazma: yazma yarıda öldürülünce Delta ve çıplak Parquet ne oluyor
docker compose exec spark spark-submit is/kesme_deneyi.py --adim hazirla
docker compose exec spark spark-submit is/kesme_deneyi.py --adim yaz --bicim delta --kat 15
docker compose exec spark spark-submit is/kesme_deneyi.py --adim yaz --bicim parquet --kat 15
docker compose exec spark spark-submit is/kesme_deneyi.py --adim kontrol

# Z10 grafikler (toplu soruların cevabı) → kanit/grafik-*.png
docker compose exec araclar python analiz/grafikler.py
```

Z7'de `yaz` adımı, yazma hedef klasöre dokunduğu anda Spark sürecini SIGKILL ile öldürür.
Parquet tarafının sonucu, öldürmenin yazmanın hangi anına denk geldiğine bağlıdır; bizim ölçümümüz `kanit/kesme_deneyi.txt`.

---

## 5. Servis deposu ölçümü (Z6)

```bash
# Toplu Parquet'ten 5 dk'lık pencere özetleri → MongoDB iot.pencereler_gecmis,
# sonra aynı sorgu 1000 kez indekssiz ve indeksli: p50 / p95 / p99 ve sorgu planı (~4 dk)
docker compose exec araclar python araclar/servis_olcum.py
```

---

## 6. Akış hattı (Z8, Z9)

İki ayrı terminal açın.

```bash
# Terminal 1 — üretici: saniyede 200 olay, Kafka 'sensorler' konusuna (Ctrl+C ile durur)
docker compose exec araclar python araclar/uretici.py --grup G231210024 --sablon iot --hiz 200

# Terminal 2 — akış işi: 30 dk watermark, update kipi, 10 s tetik, checkpoint yerel diskte
docker compose exec spark spark-submit is/akis_iot.py --watermark "30 minutes" --checkpoint-kok file:///kit/.checkpoint/
```

Akış işi her tetikte bir satır yazar (gelen, atılan, tetik süresi) ve aynı satırı
`kanit/akis/olcum_<watermark>_<kip>.jsonl` dosyasına ekler. Sonuçlar MongoDB'de:
`iot.pencereler` (sensör × 5 dk pencere özeti, `_id = sensör|pencere`, upsert) ve `iot.alarm_gunlugu`.
Belli bir süre sonra durması için `--sure <saniye>` ekleyin.

```bash
# Pano (Z9): son 1 saatin ısı haritası, alarmlar, susan sensörler → kanit/pano.png
docker compose exec araclar python araclar/pano.py
#   her 30 sn'de yeniden çizmek için:  ... pano.py --dongu 30

# Alarm uyarı süresi (kart: ≤ 600 s) — akış işi arıza saatinde çalışmışsa anlamlıdır
docker compose exec araclar python araclar/alarm_olcum.py --ayar 30minutes_update
```

Arızalı sensör grubu (sensor-136 … 145) her gün farklı bir saatte arızalanır; alarm ölçümü bu saatte yapılmalıdır.
Bizim ölçümümüz 5 Aralık 2026 17.00 (TR) arızasında yapıldı (`kanit/alarm_olcum.txt`).

### Z8 deneyleri

**Watermark karşılaştırması** (`kanit/akis/`): aynı komut `--watermark "2 minutes"`, `"10 minutes"` ve `"30 minutes"` ile,
her biri ayrı `--kanit kanit/akis/<ad>` klasörüne.

**Geç olay oranı 0.3** (`kanit/gec03/`): üç terminal.

```bash
docker compose exec spark spark-submit is/akis_iot.py --watermark "30 minutes" --checkpoint-kok file:///kit/.checkpoint/gec03/ --koleksiyon pencereler_gec03 --kanit kanit/gec03 --sure 720
docker compose exec spark spark-submit is/akis_iot.py --watermark "10 minutes" --checkpoint-kok file:///kit/.checkpoint/gec03/ --koleksiyon pencereler_gec03_10dk --kanit kanit/gec03 --sure 720
docker compose exec araclar python araclar/uretici.py --grup G231210024 --sablon iot --hiz 200 --sure 600 --gec-orani 0.3
```

**Yeniden başlatma** (`kanit/yeniden_baslatma.txt`): biri hiç durmayan referans, biri yarıda öldürülen iki akış işi.

```bash
rm -rf .checkpoint/ref .checkpoint/yb
docker compose exec mongo mongosh iot --quiet --eval 'db.pencereler_ref.drop(); db.pencereler_yb.drop()'

# Terminal 1 — referans iş
docker compose exec spark spark-submit is/akis_iot.py --checkpoint-kok file:///kit/.checkpoint/ref/ --koleksiyon pencereler_ref --kanit kanit/yb/ref --sure 600
# Terminal 2 — deney işi
docker compose exec spark spark-submit is/akis_iot.py --checkpoint-kok file:///kit/.checkpoint/yb/ --koleksiyon pencereler_yb --kanit kanit/yb/deney --sure 600
# Terminal 3 — üretici
docker compose exec araclar python araclar/uretici.py --grup G231210024 --sablon iot --hiz 200 --sure 240

# Birkaç tetik sonra deney işini ani çökme gibi öldürün:
docker compose exec spark sh -c 'for p in /proc/[0-9]*; do if grep -q "pencereler_y[b]" "$p/cmdline" 2>/dev/null; then kill -9 "${p#/proc/}"; fi; done'
# ~30 s sonra Terminal 2'de aynı checkpoint ile yeniden başlatın:
docker compose exec spark spark-submit is/akis_iot.py --checkpoint-kok file:///kit/.checkpoint/yb/ --koleksiyon pencereler_yb --kanit kanit/yb/deney --sure 300

# İki iş de bitince karşılaştırın (kayıp ve çift sayım):
docker compose exec araclar python araclar/yeniden_baslatma.py
```

---

## 7. Kırılma deneyleri (Z11)

Özet: `kanit/kirilma-deneyi.txt`. Her deneyde önce ayrı bir terminalde akış işi çalışır.

```bash
# 1) Kafka kesintisi: üretici yazarken Kafka 60 s / 390 s durdurulur, ulaşmayan olay sayılır
docker compose exec spark spark-submit is/akis_iot.py --checkpoint-kok file:///kit/.checkpoint/kk/ --koleksiyon pencereler_kk --kanit kanit/kirilma/kafka_60s
bash araclar/kirilma_kafka.sh 60 kanit/kirilma/kafka_60s .checkpoint/kk/islenmis/_checkpoint/akis_iot_30minutes_update/offsets
bash araclar/kirilma_kafka.sh 390 kanit/kirilma/kafka_390s

# 2) Tepe yük: üretici 2.000 → 10.000 → 30.000 → 60.000 olay/s, akışın geride kalması ölçülür
docker compose exec spark spark-submit is/akis_iot.py --checkpoint-kok file:///kit/.checkpoint/yuk/ --koleksiyon pencereler_yuk --kanit kanit/kirilma/yuk --sure 600
bash araclar/kirilma_yuk.sh .checkpoint/yuk/islenmis/_checkpoint/akis_iot_30minutes_update/offsets 60
#    akış işi varsayılan 1 GB sürücü belleğiyle çöker (OutOfMemoryError); aynı checkpoint'ten 4 GB ile devam:
docker compose exec spark spark-submit --driver-memory 4g is/akis_iot.py --checkpoint-kok file:///kit/.checkpoint/yuk/ --koleksiyon pencereler_yuk --kanit kanit/kirilma/yuk --sure 600
```

Kafka, `docker stop bsm461-kafka` / `docker start bsm461-kafka` ile durdurulur (betik bunu kendisi yapar).

---

## 8. Kitten farklı olanlar

| Dosya | Değişiklik | Neden |
|---|---|---|
| `docker-compose.yml` (s3 sağlık kontrolü) | `http://localhost:9333/cluster/status` → `http://s3:9333/dir/status` | SeaweedFS 4.48'de eski adres cevap vermiyor, s3 "unhealthy" kalıyordu |
| `spark-defaults.conf` | `spark.jars.packages`'a `org.mongodb.spark:mongo-spark-connector_2.12:10.4.0` eklendi | Akış işi sonuçlarını MongoDB'ye yazıyor |
| `araclar/Dockerfile` | `matplotlib==3.9.2` eklendi | Pano ve grafikler |

Kitin `is/toplu_is.py` ve `is/akis_iskelet.py` iskeletleri yerinde bırakıldı; bizim işlerimiz `is/toplu_iot.py` ve `is/akis_iot.py`.

---

## 9. Klasör düzeni ve kanıtlar

```
is/          Spark işleri: toplu_iot.py, akis_iot.py, olcumler.py, kesme_deneyi.py
analiz/      Python analiz betikleri: veriye_bak.py (veri tanıma), grafikler.py (toplu soruların grafikleri)
araclar/     üretici (kitin), servis_olcum.py, alarm_olcum.py, pano.py, yeniden_baslatma.py,
             kirilma_kafka.sh, kirilma_yuk.sh
kanit/       bütün çıktılar (rapordaki her sayının kaynağı)
```

| Bileşen | Kanıt |
|---|---|
| Ortam | `kanit/ortam.png` |
| Senaryo kartı | `kanit/senaryo.txt` |
| Veri tanıma | `kanit/toplu_uretim.txt`, `kanit/veri_tanima.txt` |
| Toplu hat | `kanit/toplu_iot.txt` |
| explain() çıktıları | `kanit/explain-1.txt` (analiz sorgusu: PartitionFilters, iki Exchange), `kanit/explain-2.txt` (broadcast join planı ve süreleri) |
| Z1–Z5 ölçümleri | `kanit/olcumler.txt`, `kanit/olcumler.csv`, `kanit/spark-ui-1/2/3.png` |
| Z6 servis | `kanit/servis_olcum.txt` |
| Z7 atomik yazma | `kanit/kesme_deneyi.txt`, `kanit/kesme_yaz_delta.txt`, `kanit/kesme_yaz_parquet.txt` |
| Z8 akış | `kanit/akis/`, `kanit/alarm_olcum.txt`, `kanit/gec03/`, `kanit/yeniden_baslatma.txt`, `kanit/yb/` |
| Z9 pano | `kanit/pano.png`, `kanit/pano.txt` |
| Z10 grafikler | `kanit/grafik-1-model.png`, `kanit/grafik-2-gun-saat.png`, `kanit/grafik-3-kayip.png`, `kanit/grafikler.txt` |
| Z11 kırılma | `kanit/kirilma-deneyi.txt`, `kanit/kirilma/` |

Kanıt dosyalarımız `<komut> | tee kanit/<ad>.txt` ile kaydedildi. Bu README'deki komutlar `tee` olmadan yazıldı ki
yeniden çalıştırmak kanıtları ezmesin; yalnızca `olcumler.py` (`kanit/olcumler.csv`'ye satır ekler), `grafikler.py`,
`pano.py` ve akış işi (`kanit/akis/*.jsonl`) dosya yazar.
`kanit/olcumler.csv` bütün ölçümlerin tek tablosudur: Z1–Z5 satırlarını `olcumler.py` yazdı, Z6–Z11 satırları
ilgili kanıt dosyalarındaki sonuçlardan eklendi (açıklama sütununda kaynak dosya yazılı). Denemeden sonra kanıtları geri almak için:

```bash
git checkout -- kanit && git clean -fd kanit
```

---

## 10. Durdurmak

```bash
docker compose --profile servis stop                                       # durdur, sonra "docker compose --profile servis start"
docker compose --profile arama --profile pano --profile servis down -v     # kapsayıcıları ve BÜTÜN veriyi sil
```
