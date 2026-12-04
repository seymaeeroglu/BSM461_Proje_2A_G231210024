# -*- coding: utf-8 -*-
"""TOPLU HAT · IoT sensör (grup G231210024)

ham JSON (S3) → tekrar ayıklama → kirli kayıt ayırma / düzeltme → sensör bilgisiyle join
→ Parquet (tarih bölümlü) → Delta tablosu (sürümler, zaman yolculuğu) → analiz sorguları + explain()

Çalıştırma (önce toplu veri üretin):
  docker compose exec araclar python araclar/uretici.py --grup G231210024 --sablon iot --toplu 2000000 --gun 14
  docker compose exec spark spark-submit is/toplu_iot.py | tee kanit/toplu_iot.txt
"""
import argparse, time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

ap = argparse.ArgumentParser()
ap.add_argument("--kok", default="s3a://", help="depo kökü (varsayılan s3a://)")
a = ap.parse_args()

HAM      = f"{a.kok}ham/iot/"
SENSOR   = f"{a.kok}ham/boyut/iot/sensorler.csv"
PARQUET  = f"{a.kok}islenmis/iot/"
KARANTINA = f"{a.kok}islenmis/iot_karantina/"
TABLO    = f"{a.kok}tablolar/iot"

ANORMAL_TITRESIM = 1.0   # normal ölçümler ~0,2 ± 0,05; arıza anında 1,5–4,0 (veri tanıma, kanit/veri_tanima.txt)

spark = SparkSession.builder.appName("toplu-iot").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")   # olay_zamani UTC ("...Z"); TR saati ayrıca hesaplanır


def baslik(metin):
    print("\n" + "═" * 70 + f"\n{metin}\n" + "═" * 70)


def sure(t0):
    return f"{time.time() - t0:.1f} s"


# ── 1. Ham veriyi oku (şema elle verilir: çıkarım için veri fazladan okunmaz) ──
baslik("1) HAM VERİ")
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
t0 = time.time()
ham = spark.read.schema(SEMA).json(HAM).drop("tarih")
n_ham = ham.count()
print(f"ham satır: {n_ham:,}   ({sure(t0)})")

# ── 2. Tekrar eden kayıtlar ───────────────────────────────────────────────
baslik("2) TEKRAR EDEN KAYITLAR")
t0 = time.time()
tekil = ham.dropDuplicates()
n_tekil = tekil.count()
print(f"tekrar eden (atılan): {n_ham - n_tekil:,}   kalan: {n_tekil:,}   ({sure(t0)})")

# ── 3. Kirli kayıtlar: düzeltilebilen düzeltilir, düzeltilemeyen karantinaya ──
baslik("3) KİRLİ KAYITLAR")
sensorler = (spark.read.option("header", True).option("inferSchema", True).csv(SENSOR)
             .withColumnRenamed("bolge", "sensor_bolge"))
print(f"sensör tablosu: {sensorler.count()} satır")

# bolge boşsa sensör tablosundan doldurulabilir (her sensörün bölgesi sabit) → DÜZELT
# sensor_id, olay_zamani ya da bir ölçüm boşsa düzeltilemez → KARANTİNA (silinmez, ayrı saklanır)
birlesik = tekil.join(F.broadcast(sensorler), "sensor_id", "left")
n_bolge_duzeltilen = birlesik.filter(F.col("bolge").isNull() & F.col("sensor_bolge").isNotNull()).count()
birlesik = birlesik.withColumn("bolge", F.coalesce("bolge", "sensor_bolge")).drop("sensor_bolge")

kirli_kosul = (F.col("sensor_id").isNull() | F.col("olay_zamani").isNull() | F.col("bolge").isNull()
               | F.col("sicaklik").isNull() | F.col("nem").isNull() | F.col("titresim").isNull())
karantina = (birlesik.filter(kirli_kosul)
             .withColumn("neden", F.concat_ws(",",
                 *[F.when(F.col(c).isNull(), F.lit(f"{c}_bos")) for c in
                   ["sensor_id", "olay_zamani", "bolge", "sicaklik", "nem", "titresim"]])))
temiz = birlesik.filter(~kirli_kosul)

print(f"bolge boştu, sensör tablosundan düzeltildi: {n_bolge_duzeltilen:,}")
print("karantinaya alınan (düzeltilemeyen) kayıtlar, nedene göre:")
karantina.groupBy("neden").count().orderBy(F.desc("count")).show(truncate=False)
t0 = time.time()
karantina.write.mode("overwrite").parquet(KARANTINA)
n_karantina = spark.read.parquet(KARANTINA).count()
print(f"karantina yazıldı: {KARANTINA}  {n_karantina:,} satır   ({sure(t0)})")

# ── 4. Zenginleştir ───────────────────────────────────────────────────────
temiz = (temiz
         .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
         .withColumn("tarih", F.to_date("olay_zamani"))
         .withColumn("tr_saat", F.hour(F.from_utc_timestamp("olay_zamani", "Europe/Istanbul")))
         .withColumn("anormal", F.col("titresim") > ANORMAL_TITRESIM))

# ── 5. Parquet (tarih bölümlü) ────────────────────────────────────────────
baslik("4) PARQUET")
t0 = time.time()
temiz.repartition("tarih").write.mode("overwrite").partitionBy("tarih").parquet(PARQUET)
pq = spark.read.parquet(PARQUET)
n_temiz = pq.count()
dosya = len(pq.inputFiles())
print(f"Parquet yazıldı: {PARQUET}   {n_temiz:,} satır · {dosya} dosya · {pq.select('tarih').distinct().count()} bölüm (gün)   ({sure(t0)})")
print(f"denetim: ham {n_ham:,} = tekrar {n_ham - n_tekil:,} + karantina {n_karantina:,} + temiz {n_temiz:,}"
      f"  → {'TUTARLI ✅' if n_ham == (n_ham - n_tekil) + n_karantina + n_temiz else 'TUTARSIZ ❌'}")

# ── 6. Delta tablosu: sürüm 0 yaz, sürüm 1 sil (saklama), sürüm 2 geri al ─
baslik("5) DELTA TABLOSU · sürümler ve zaman yolculuğu")
t0 = time.time()
pq.write.format("delta").mode("overwrite").partitionBy("tarih").save(TABLO)
print(f"sürüm 0 yazıldı ({sure(t0)})")
dt = DeltaTable.forPath(spark, TABLO)
en_eski = spark.read.format("delta").load(TABLO).agg(F.min("tarih")).first()[0]
dt.delete(F.col("tarih") == F.lit(en_eski))          # saklama süresi dolan en eski gün silinir
n_v1 = spark.read.format("delta").load(TABLO).count()
n_v0 = spark.read.format("delta").option("versionAsOf", 0).load(TABLO).count()
print(f"sürüm 1: en eski gün ({en_eski}) silindi → {n_v1:,} satır")
print(f"zaman yolculuğu: sürüm 0 hâlâ okunabiliyor → {n_v0:,} satır")
dt.restoreToVersion(0)                                 # yanlışlıkla silme senaryosu: geri al
print(f"sürüm 2: sürüm 0'a geri dönüldü → {spark.read.format('delta').load(TABLO).count():,} satır")
spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "timestamp", "operation").show(truncate=False)

tablo = spark.read.format("delta").load(TABLO)

# ── 7. Analiz sorguları ───────────────────────────────────────────────────
baslik("6) ANALİZ · modele göre anormal ölçüm oranı (son 7 gün) + fiziksel plan")
son_gun = tablo.agg(F.max("tarih")).first()[0]
sorgu = (tablo.filter(F.col("tarih") > F.date_sub(F.lit(son_gun), 7))
              .groupBy("model")
              .agg(F.count("*").alias("olcum"), F.sum(F.col("anormal").cast("int")).alias("anormal"))
              .withColumn("yuzde", F.round(100 * F.col("anormal") / F.col("olcum"), 2))
              .orderBy(F.desc("yuzde")))
sorgu.explain(mode="formatted")
t0 = time.time()
sorgu.show(truncate=False)
print(f"sorgu süresi: {sure(t0)}")

baslik("7) ANALİZ · her gün anormalliğin yoğunlaştığı saat ve o saatteki sensörler")
gun_saat = (tablo.filter("anormal").groupBy("tarih", "tr_saat")
            .agg(F.count("*").alias("anormal"), F.array_sort(F.collect_set("sensor_id")).alias("sensorler"))
            .withColumn("sira", F.row_number().over(Window.partitionBy("tarih").orderBy(F.desc("anormal"))))
            .filter("sira = 1").drop("sira").orderBy("tarih"))
gun_saat.show(20, truncate=False)

baslik("8) ANALİZ · eksik ölçüm gönderen sensörler (ortalamanın %95'inden az)")
sensor_say = tablo.groupBy("sensor_id", "model").agg(F.count("*").alias("olcum"))
ort = sensor_say.agg(F.avg("olcum")).first()[0]
(sensor_say.withColumn("ortalamaya_gore_yuzde", F.round(100 * F.col("olcum") / F.lit(ort), 1))
           .filter(F.col("ortalamaya_gore_yuzde") < 95).orderBy("olcum").show(30, truncate=False))
print(f"sensör başına ortalama ölçüm: {ort:,.0f}")

# ── 8. Çarpıklık ──────────────────────────────────────────────────────────
baslik("9) ÇARPIKLIK · sensor_id anahtarı")
en_buyuk = sensor_say.agg(F.max("olcum")).first()[0]
print(f"en büyük sensörün payı: %{100 * en_buyuk / n_temiz:.2f}   (eşit dağılımda: %{100 / 200:.2f})")
print(f"en dolu ÷ ortalama: {en_buyuk / ort:.2f}   (1'e yakınsa çarpıklık yok)")

spark.stop()
