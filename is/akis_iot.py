# -*- coding: utf-8 -*-
"""AKIŞ HATTI · IoT sensör (grup G231210024)

Kafka 'sensorler' → kirli kayıt süzme → tekrar ayıklama (watermark içinde) → 5 dk'lık pencerede
sensör başına özet + anormallik → MongoDB (pencere özeti + alarm kaydı) · her tetikte ölçüm satırı.

Çalıştırma (iki ayrı terminal):
  1) docker compose exec araclar python araclar/uretici.py --grup G231210024 --sablon iot --hiz 200
  2) docker compose exec spark spark-submit is/akis_iot.py --watermark "30 minutes"

Seçenekler: --watermark "2 minutes" · --kip update|append · --sure 600 (saniye sonra dur)
Her tetiğin ölçümü kanit/akis/olcum_<watermark>_<kip>.jsonl dosyasına yazılır.
"""
import argparse, json, os, time
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--watermark", default="30 minutes", help="geç olay için bekleme süresi")
ap.add_argument("--pencere", default="5 minutes", help="pencere boyu")
ap.add_argument("--tetik", default="10 seconds", help="kaç saniyede bir sonuç üretilsin")
ap.add_argument("--kip", default="update", choices=["update", "append"],
                help="update: pencere açıkken ara sonuç · append: yalnızca pencere kapanınca")
ap.add_argument("--baslangic", default="latest", choices=["latest", "earliest"],
                help="checkpoint YOKSA Kafka'nın neresinden başlansın (checkpoint varsa kaldığı yerden devam eder)")
ap.add_argument("--sure", type=int, default=0, help="kaç saniye sonra dursun (0 = Ctrl+C'ye kadar)")
ap.add_argument("--esik", type=int, default=3, help="alarm için pencerede en az kaç anormal ölçüm")
ap.add_argument("--esik-oran", type=float, default=0.10,
                help="alarm için anormal ölçümlerin pencere içindeki en az payı (normalde ~%%0,3, arızada ~%%50)")
ap.add_argument("--kafka", default="kafka:29092")
ap.add_argument("--mongo", default="mongodb://mongo:27017")
ap.add_argument("--kok", default="s3a://", help="depo kökü (checkpoint ve sensör tablosu)")
ap.add_argument("--kanit", default="kanit/akis", help="ölçüm dosyalarının klasörü")
ap.add_argument("--koleksiyon", default="pencereler", help="pencere özetlerinin MongoDB koleksiyonu")
ap.add_argument("--checkpoint-kok", default=None,
                help="checkpoint kökü (varsayılan: --kok, yani S3). Ör. file:///kit/.checkpoint/ → yerel disk")
a = ap.parse_args()

etiket = f"{a.watermark.replace(' ', '')}_{a.kip}"                 # ör. 30minutes_update
CHECKPOINT = f"{a.checkpoint_kok or a.kok}islenmis/_checkpoint/akis_iot_{etiket}/"     # her ayar kendi checkpoint'i
SENSOR = f"{a.kok}ham/boyut/iot/sensorler.csv"
ANORMAL_TITRESIM = 1.0                                             # toplu hatla aynı eşik
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"

spark = SparkSession.builder.appName(f"akis-iot-{etiket}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")

sensorler = (spark.read.option("header", True).option("inferSchema", True).csv(SENSOR)
             .select("sensor_id", "model").cache())
sensorler.count()

# ── 1. Kafka'dan oku ──────────────────────────────────────────────────────
ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", a.kafka)
       .option("subscribe", "sensorler")
       .option("startingOffsets", a.baslangic)
       .option("maxOffsetsPerTrigger", 200_000)        # bir tetikte en fazla bu kadar olay (geri birikme koruması)
       .load())

olaylar = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                      F.col("timestamp").alias("kafka_zamani"))
              .select("o.*", "kafka_zamani")
              .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))

# ── 2. Kirli kayıtları süz ────────────────────────────────────────────────
# Akışta düzeltilemeyen kayıt (sensör adı, zaman ya da ölçüm boş) pencereye girmez.
# Toplu hat aynı kayıtları karantinaya alır (kanit/toplu_iot.txt); akışta ham veri zaten S3/Kafka'da durur.
temiz = olaylar.filter(F.col("sensor_id").isNotNull() & F.col("olay_zamani").isNotNull()
                       & F.col("sicaklik").isNotNull() & F.col("titresim").isNotNull())

# ── 3. Watermark + tekrar ayıklama + pencere ──────────────────────────────
# Watermark = "en büyük olay zamanı − bekleme süresi". Bundan eski olay geç sayılır ve ATILIR.
# Tekrar eden olay (aynı sensör, aynı an) watermark süresince hatırlanır ve ikinci kez sayılmaz.
pencereli = (temiz
             .withWatermark("olay_zamani", a.watermark)
             .dropDuplicatesWithinWatermark(["sensor_id", "olay_zamani"])
             .groupBy(F.window("olay_zamani", a.pencere).alias("p"), "sensor_id")
             .agg(F.count("*").alias("olcum"),
                  F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik"),
                  F.max("sicaklik").alias("max_sicaklik"),
                  F.max("titresim").alias("max_titresim"),
                  F.sum((F.col("titresim") > ANORMAL_TITRESIM).cast("int")).alias("anormal"),
                  F.min(F.when(F.col("titresim") > ANORMAL_TITRESIM, F.col("olay_zamani"))).alias("ilk_anormal"),
                  F.max("olay_zamani").alias("son_olay")))


# ── 4. Her tetikte: MongoDB'ye yaz (idempotent) ───────────────────────────
def mongo_yaz(df, koleksiyon):
    (df.write.format("mongodb").mode("append")
       .option("connection.uri", a.mongo).option("database", "iot").option("collection", koleksiyon)
       .save())


def tetik_isle(df, batch_id):
    yazilma = datetime.now(timezone.utc).replace(tzinfo=None)
    sonuc = (df.join(F.broadcast(sensorler), "sensor_id", "left")
               .withColumn("pencere_bas", F.col("p.start")).withColumn("pencere_bit", F.col("p.end")).drop("p")
               # _id = sensör + pencere: aynı pencere tekrar yazılırsa ÜZERİNE yazılır (çift kayıt olmaz)
               .withColumn("_id", F.concat_ws("|", "sensor_id", F.date_format("pencere_bas", "yyyy-MM-dd'T'HH:mm")))
               .withColumn("alarm", (F.col("anormal") >= a.esik) & (F.col("anormal") / F.col("olcum") >= a.esik_oran))
               .withColumn("yazilma", F.lit(yazilma).cast("timestamp"))
               .withColumn("ayar", F.lit(etiket))
               .cache())
    if sonuc.isEmpty():
        sonuc.unpersist()
        return
    mongo_yaz(sonuc, a.koleksiyon)
    # alarm günlüğü: her tetikteki alarm ayrı satır (ilk ne zaman yazıldığı = uyarı süresi ölçümü)
    alarmlar = (sonuc.filter("alarm")
                .withColumn("_id", F.concat_ws("|", "_id", F.lit(etiket), F.lit(str(batch_id))))
                .withColumn("uyari_suresi_s",
                            F.col("yazilma").cast("double") - F.col("ilk_anormal").cast("double")))
    if not alarmlar.isEmpty():
        mongo_yaz(alarmlar, "alarm_gunlugu")
    sonuc.unpersist()


sorgu = (pencereli.writeStream.outputMode(a.kip)
         .foreachBatch(tetik_isle)
         .option("checkpointLocation", CHECKPOINT)
         .trigger(processingTime=a.tetik)
         .start())

# ── 5. Ölçüm: her tetiğin hızı, gecikmesi ve watermark'ın attığı olay sayısı ─
os.makedirs(a.kanit, exist_ok=True)
olcum_yolu = os.path.join(a.kanit, f"olcum_{etiket}.jsonl")
print(f"\n▶ akış başladı · watermark {a.watermark} · pencere {a.pencere} · kip {a.kip} · tetik {a.tetik}")
print(f"  checkpoint: {CHECKPOINT}\n  ölçüm dosyası: {olcum_yolu}\n")
print(f"{'tetik':>5} {'gelen':>7} {'olay/s':>7} {'işlenen/s':>9} {'süre ms':>8} {'watermark (UTC)':>20} "
      f"{'atılan(geç)':>11} {'toplam gelen':>12} {'toplam atılan':>13} {'oran':>7}")
son_id, top_gelen, top_atilan, t_bas = -1, 0, 0, time.time()
try:
    with open(olcum_yolu, "a") as f:
        while sorgu.isActive:
            time.sleep(2)
            p = sorgu.lastProgress
            if p and p["batchId"] != son_id:
                son_id = p["batchId"]
                gelen = p["numInputRows"]
                atilan = sum(op.get("numRowsDroppedByWatermark", 0) for op in p.get("stateOperators", []))
                top_gelen += gelen
                top_atilan += atilan
                oran = 100 * top_atilan / top_gelen if top_gelen else 0
                wm = p.get("eventTime", {}).get("watermark", "-")[:19]
                print(f"{p['batchId']:>5} {gelen:>7} {p.get('inputRowsPerSecond', 0):>7.0f} "
                      f"{p.get('processedRowsPerSecond', 0):>9.0f} {p['durationMs'].get('triggerExecution', 0):>8} "
                      f"{wm:>20} {atilan:>11} {top_gelen:>12} {top_atilan:>13} {oran:>6.2f}%", flush=True)
                f.write(json.dumps({"zaman": p["timestamp"], "tetik": p["batchId"], "gelen": gelen,
                                    "girdi_hizi": p.get("inputRowsPerSecond"), "islem_hizi": p.get("processedRowsPerSecond"),
                                    "sure_ms": p["durationMs"], "watermark": wm, "atilan_gec": atilan,
                                    "toplam_gelen": top_gelen, "toplam_atilan": top_atilan,
                                    "durum_satiri": sum(op.get("numRowsTotal", 0) for op in p.get("stateOperators", [])),
                                    "ayar": etiket}) + "\n")
                f.flush()
            if a.sure and time.time() - t_bas > a.sure:
                print(f"\n⏹  {a.sure} s doldu, akış durduruluyor")
                sorgu.stop()
except KeyboardInterrupt:
    print("\n⏹  Ctrl+C, akış durduruluyor")
    sorgu.stop()

oran = 100 * top_atilan / top_gelen if top_gelen else 0
print(f"\nÖZET · ayar {etiket}: toplam gelen {top_gelen:,} · watermark nedeniyle atılan {top_atilan:,} (%{oran:.3f})")
spark.stop()
