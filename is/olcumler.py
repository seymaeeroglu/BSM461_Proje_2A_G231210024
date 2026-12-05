# -*- coding: utf-8 -*-
"""ÖLÇÜMLER · Z1 ölçek · Z2 dosya biçimi · Z3 bölüm anahtarı · Z4 dosya düzeni · Z5 performans kararı
(grup G231210024 · şablon iot)

Önce toplu hat çalışmış olmalı (is/toplu_iot.py → s3a://islenmis/iot/ ve s3a://tablolar/iot).
Her ölçüm kanit/olcumler.csv dosyasına bir satır olarak eklenir (ne, kaç kez, sonuç, birim).

  docker compose exec spark spark-submit is/olcumler.py | tee kanit/olcumler.txt

İş sonunda Spark UI açık bekler (http://localhost:4040): Stages ekranının görüntüsünü
kanit/spark-ui-1.png olarak kaydedin, sonra Enter'a basın.
"""
import argparse, csv, os, statistics, time
from datetime import datetime
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--kok", default="s3a://", help="depo kökü")
ap.add_argument("--tekrar", type=int, default=3, help="her süre ölçümü kaç kez tekrarlansın (ısınma hariç)")
ap.add_argument("--csv", default="kanit/olcumler.csv")
ap.add_argument("--hiz", type=float, default=60000, help="senaryo kartı: ortalama olay/s")
ap.add_argument("--tepe", type=float, default=4, help="senaryo kartı: tepe çarpanı")
ap.add_argument("--saklama", type=int, default=365, help="senaryo kartı: saklama günü")
ap.add_argument("--ui-bekleme", action="store_true", help="sonda Enter beklemeden kapan")
a = ap.parse_args()

HAM     = f"{a.kok}ham/iot/"
SENSOR  = f"{a.kok}ham/boyut/iot/sensorler.csv"
PARQUET = f"{a.kok}islenmis/iot/"
TABLO   = f"{a.kok}tablolar/iot"
KODEK   = f"{a.kok}islenmis/kodek_deneyi/"
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"

spark = SparkSession.builder.appName("olcumler").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")
cekirdek = spark.sparkContext.defaultParallelism

# ── yardımcılar ───────────────────────────────────────────────────────────
yeni = not os.path.exists(a.csv)
os.makedirs(os.path.dirname(a.csv) or ".", exist_ok=True)
csv_dosya = open(a.csv, "a", newline="", encoding="utf-8")
yazici = csv.writer(csv_dosya)
if yeni:
    yazici.writerow(["zaman", "bilesen", "olcum", "deger", "birim", "tekrar", "aciklama"])


def kaydet(bilesen, olcum, deger, birim, tekrar=1, aciklama=""):
    deger = round(deger, 4) if isinstance(deger, float) else deger
    yazici.writerow([datetime.now().strftime("%Y-%m-%d %H:%M"), bilesen, olcum, deger, birim, tekrar, aciklama])
    csv_dosya.flush()


def baslik(m):
    print("\n" + "═" * 70 + f"\n{m}\n" + "═" * 70, flush=True)


def boyut(yol):
    """Klasördeki toplam bayt ve dosya sayısı (S3'te listeleme ile)."""
    p = spark._jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    ozet = fs.getContentSummary(p)
    return ozet.getLength(), ozet.getFileCount()


def sure_olc(is_, n=a.tekrar):
    """Bir ısınma çalıştırması (sayılmaz) + n ölçüm. Saniye listesi döner."""
    is_()
    sureler = []
    for _ in range(n):
        t = time.perf_counter()
        is_()
        sureler.append(time.perf_counter() - t)
    return sureler


def ozet(s):
    return f"ort {statistics.mean(s):.2f} s (min {min(s):.2f} · max {max(s):.2f} · {len(s)} tekrar)"


def mb(b):
    return b / 1e6


print(f"makine: Spark local · {cekirdek} çekirdek · tekrar {a.tekrar} (+1 ısınma) · csv {a.csv}")

# ── 1. Z1 · olay başına bayt ve hacim ─────────────────────────────────────
baslik("1) Z1 · OLAY BAŞINA BAYT ve SAKLAMA HACMİ")
ham_bayt, ham_dosya = boyut(HAM)
pq_bayt, pq_dosya = boyut(PARQUET)
satir = spark.read.text(HAM)
n_ham = satir.count()
ort_json = satir.agg(F.avg(F.octet_length("value"))).first()[0] + 1        # +1: satır sonu
pq = spark.read.parquet(PARQUET)
n_pq = pq.count()
pq_olay = pq_bayt / n_pq
print(f"ham JSON   : {n_ham:,} satır · {mb(ham_bayt):.1f} MB · {ham_dosya} dosya · olay başına {ort_json:.1f} bayt")
print(f"Parquet    : {n_pq:,} satır · {mb(pq_bayt):.1f} MB · {pq_dosya} dosya · olay başına {pq_olay:.1f} bayt "
      f"(temizlenmiş + model, tarih, tr_saat, anormal sütunları eklenmiş)")
print(f"sıkışma    : Parquet / JSON = {pq_bayt / ham_bayt:.3f}  (≈ {ham_bayt / pq_bayt:.1f} kat küçük)")
kaydet("Z1", "json_olay_basina_bayt", ort_json, "bayt", 1, f"{n_ham} satır ortalaması")
kaydet("Z1", "parquet_olay_basina_bayt", pq_olay, "bayt", 1, f"{mb(pq_bayt):.1f} MB / {n_pq} satır")

gunluk = a.hiz * 86400
print(f"\nsenaryo: ortalama {a.hiz:,.0f} olay/s · tepe ×{a.tepe:g} = {a.hiz * a.tepe:,.0f} olay/s · saklama {a.saklama} gün")
print(f"günde {gunluk:,.0f} olay ({gunluk / 1e9:.2f} milyar)")
print(f"{'ölçek':<8} {'JSON / gün':>12} {'JSON / saklama':>16} {'Parquet / gün':>15} {'Parquet / saklama':>19} {'tepe giriş':>12}")
for kat in (1, 10, 100):
    j_gun = gunluk * kat * ort_json / 1e12
    p_gun = gunluk * kat * pq_olay / 1e12
    tepe_mb = a.hiz * a.tepe * kat * ort_json / 1e6
    print(f"{'×' + str(kat):<8} {j_gun:>9.2f} TB {j_gun * a.saklama:>13.1f} TB {p_gun:>12.2f} TB {p_gun * a.saklama:>16.1f} TB "
          f"{tepe_mb:>8.0f} MB/s")
    kaydet("Z1", f"hacim_x{kat}_json_saklama", j_gun * a.saklama, "TB", 1, f"{a.hiz:g} olay/s × {kat} × {ort_json:.0f} B × 86400 × {a.saklama}")
    kaydet("Z1", f"hacim_x{kat}_parquet_saklama", p_gun * a.saklama, "TB", 1, f"Parquet {pq_olay:.1f} B/olay ile")
    kaydet("Z1", f"tepe_giris_x{kat}", tepe_mb, "MB/s", 1, f"{a.hiz * a.tepe * kat:,.0f} olay/s JSON")

# ── 2. Z2 · JSON ↔ Parquet, aynı sorgu ────────────────────────────────────
baslik("2) Z2 · AYNI SORGU İKİ BİÇİMDE · sensör başına anormal ölçüm sayısı")


def sorgu(df):
    return df.filter(F.col("titresim") > 1.0).groupBy("sensor_id").count().collect()


s_json = sure_olc(lambda: sorgu(spark.read.schema(SEMA).json(HAM)))
s_pq = sure_olc(lambda: sorgu(spark.read.parquet(PARQUET)))
print(f"JSON    : {ozet(s_json)}")
print(f"Parquet : {ozet(s_pq)}   → {statistics.mean(s_json) / statistics.mean(s_pq):.1f} kat hızlı")
kaydet("Z2", "sorgu_json", statistics.mean(s_json), "s", a.tekrar, "titresim>1 sensör başına sayım, şema elle verildi")
kaydet("Z2", "sorgu_parquet", statistics.mean(s_pq), "s", a.tekrar, "aynı sorgu")
kaydet("Z2", "boyut_json", mb(ham_bayt), "MB", 1, f"{ham_dosya} dosya")
kaydet("Z2", "boyut_parquet_snappy", mb(pq_bayt), "MB", 1, f"{pq_dosya} dosya (toplu hat çıktısı, varsayılan kodek)")

baslik("3) Z2 · SIKIŞTIRMA KODEĞİ · snappy / zstd / gzip")
kaynak = spark.read.parquet(PARQUET).cache()
kaynak.count()
oran_bas = "JSON'a oran"
print(f"{'kodek':<8} {'yazma s':>8} {'boyut MB':>9} {oran_bas:>12} {'okuma (sorgu) s':>16}")
for kodek in ("snappy", "zstd", "gzip"):
    yol = f"{KODEK}{kodek}/"
    t = time.perf_counter()
    kaynak.write.mode("overwrite").option("compression", kodek).partitionBy("tarih").parquet(yol)
    yazma = time.perf_counter() - t
    b, _ = boyut(yol)
    s = sure_olc(lambda: sorgu(spark.read.parquet(yol)))
    print(f"{kodek:<8} {yazma:>8.1f} {mb(b):>9.1f} {b / ham_bayt:>12.3f} {statistics.mean(s):>16.2f}")
    kaydet("Z2", f"kodek_{kodek}_boyut", mb(b), "MB", 1, f"yazma {yazma:.1f} s")
    kaydet("Z2", f"kodek_{kodek}_okuma", statistics.mean(s), "s", a.tekrar, "aynı sorgu")
kaynak.unpersist()

# ── 3. Z3 · bölüm anahtarı adayları ───────────────────────────────────────
baslik("4) Z3 · BÖLÜM ANAHTARI ADAYLARI · 8 bölüme dağıtınca en dolu ÷ ortalama")
print(f"{'anahtar':<10} {'farklı değer':>12} {'en büyük pay':>13} {'8 bölüm: en dolu÷ort':>21} {'boş bölüm':>10}")
for anahtar in ("sensor_id", "bolge", "model", "tarih", "tr_saat"):
    dagilim = pq.groupBy(anahtar).count()
    farkli = dagilim.count()
    en_buyuk = dagilim.agg(F.max("count")).first()[0]
    bolum = pq.groupBy(F.pmod(F.hash(anahtar), F.lit(8)).alias("b")).count().collect()
    dolu = [r["count"] for r in bolum]
    oran = max(dolu) / (n_pq / 8)
    print(f"{anahtar:<10} {farkli:>12} {100 * en_buyuk / n_pq:>12.2f}% {oran:>21.2f} {8 - len(dolu):>10}")
    kaydet("Z3", f"anahtar_{anahtar}_8bolum_endolu_ort", oran, "oran", 1,
           f"{farkli} farklı değer · en büyük pay %{100 * en_buyuk / n_pq:.2f} · boş bölüm {8 - len(dolu)}")

# ── 4. Z4 · dosya düzeni ──────────────────────────────────────────────────
baslik("5) Z4 · DOSYA SAYISI ve ORTALAMA BOYUT")
for ad, yol in (("ham JSON", HAM), ("Parquet", PARQUET), ("Delta tablo", TABLO)):
    b, n = boyut(yol)
    print(f"{ad:<12} {n:>5} dosya · toplam {mb(b):8.1f} MB · ortalama {mb(b) / max(n, 1):6.2f} MB/dosya")
    kaydet("Z4", f"dosya_{ad.split()[0].lower()}", n, "dosya", 1, f"toplam {mb(b):.1f} MB · ort {mb(b) / max(n, 1):.2f} MB")

# ── 5. Z5 · performans kararı: join stratejisi ve shuffle bölüm sayısı ────
baslik("6) Z5 · PERFORMANS KARARI · broadcast join ↔ sort-merge join · shuffle bölümü 8 ↔ 200")
sensorler = spark.read.option("header", True).option("inferSchema", True).csv(SENSOR).select("sensor_id", "model")
olaylar = spark.read.parquet(PARQUET).drop("model")


def join_sorgu():
    return (olaylar.join(sensorler, "sensor_id")
            .groupBy("model").agg(F.count("*").alias("olcum"), F.sum(F.col("anormal").cast("int")).alias("anormal")))


def strateji():
    plan = join_sorgu()._jdf.queryExecution().executedPlan().toString()
    return "BroadcastHashJoin" if "BroadcastHashJoin" in plan else ("SortMergeJoin" if "SortMergeJoin" in plan else "?")


denemeler = [("broadcast · 8 bölüm", "10485760", "8"),
             ("sort-merge · 8 bölüm", "-1", "8"),
             ("broadcast · 200 bölüm", "10485760", "200")]
sonuc = {}
for ad, esik, bolum in denemeler:
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", esik)
    spark.conf.set("spark.sql.shuffle.partitions", bolum)
    spark.conf.set("spark.sql.adaptive.enabled", "false")       # AQE kararı değiştirmesin: ayarın etkisini ölçüyoruz
    s = sure_olc(lambda: join_sorgu().collect())
    sonuc[ad] = statistics.mean(s)
    print(f"{ad:<22} plan: {strateji():<17} {ozet(s)}")
    kaydet("Z5", f"join_{ad.replace(' · ', '_').replace(' ', '')}", statistics.mean(s), "s", a.tekrar,
           f"plan {strateji()} · AQE kapalı")
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")
spark.conf.set("spark.sql.shuffle.partitions", "8")
b, sm, b200 = sonuc["broadcast · 8 bölüm"], sonuc["sort-merge · 8 bölüm"], sonuc["broadcast · 200 bölüm"]
print(f"\nbroadcast, sort-merge'e göre {sm / b:.2f} kat · 8 bölüm, 200 bölüme göre {b200 / b:.2f} kat")

print("\nKazanan ayarın planı (broadcast · 8 bölüm):")
join_sorgu().explain(mode="formatted")

csv_dosya.close()
print(f"\n✓ ölçümler {a.csv} dosyasına eklendi")
if not a.ui_bekleme:
    try:
        input("\n▶ Spark UI: http://localhost:4040 → Stages ekranının görüntüsünü kanit/spark-ui-1.png olarak "
              "kaydedin, sonra Enter'a basın… ")
    except EOFError:
        pass
spark.stop()
