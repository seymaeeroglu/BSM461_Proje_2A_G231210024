# -*- coding: utf-8 -*-
"""Z7 · ATOMİK YAZMA DENEYİ · yazma yarıda kesilirse tablo bozulur mu? (grup G231210024)

Aynı veriyi (temiz Parquet × --kat) iki hedefe yazar: Delta tablosu ve çıplak Parquet klasörü.
Önce ikisi de bir kez TAM yazılır (sağlam sürüm). Sonra üzerine yazma başlar ve ortasında süreç öldürülür.
Ardından "kontrol" adımı iki hedefi okur ve karşılaştırır.

  1) docker compose exec spark spark-submit is/kesme_deneyi.py --adim hazirla        (iki hedef tam yazılır)
  2) docker compose exec spark spark-submit is/kesme_deneyi.py --adim yaz --bicim delta --kat 15   | tee kanit/kesme_yaz_delta.txt
  3) docker compose exec spark spark-submit is/kesme_deneyi.py --adim yaz --bicim parquet --kat 15 | tee kanit/kesme_yaz_parquet.txt
     (yaz adımı, yazmanın hedef klasöre dokunduğunu görür görmez Spark sürecini SIGKILL ile öldürür:
      elektrik kesilmesi / makine çökmesi gibi ani bir kesinti. İsterseniz --kendin-kes ile elle Ctrl+C de basabilirsiniz.)
  4) docker compose exec spark spark-submit is/kesme_deneyi.py --adim kontrol | tee kanit/kesme_deneyi.txt
"""
import argparse, os, signal, threading, time
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--adim", required=True, choices=["hazirla", "yaz", "kontrol"])
ap.add_argument("--bicim", choices=["delta", "parquet"])
ap.add_argument("--kat", type=int, default=5, help="veri kaç kat büyütülsün (yazma kesilecek kadar uzun sürsün)")
ap.add_argument("--kok", default="s3a://")
ap.add_argument("--kendin-kes", action="store_true", help="otomatik öldürme yok, Ctrl+C ile siz kesin")
a = ap.parse_args()

KAYNAK = f"{a.kok}islenmis/iot/"
HEDEF = {"delta": f"{a.kok}tablolar/kesme_delta", "parquet": f"{a.kok}islenmis/kesme_parquet/"}

spark = SparkSession.builder.appName(f"kesme-{a.adim}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


def veri():
    tek = spark.read.parquet(KAYNAK)
    df = tek
    for i in range(1, a.kat):
        df = df.unionByName(tek.withColumn("sicaklik", F.col("sicaklik") + F.lit(i * 0.001)))
    return df.repartition(40)          # 40 dosya: yazma birkaç adımda ilerler, kesmeye fırsat olur


def yaz(bicim):
    t = time.time()
    w = veri().write.mode("overwrite")
    (w.format("delta").save(HEDEF["delta"]) if bicim == "delta" else w.parquet(HEDEF["parquet"]))
    print(f"✓ {bicim} yazıldı ({time.time() - t:.1f} s)")


def dosyalar(yol):
    p = spark._jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return None, False
    adlar = [s.getPath().getName() for s in fs.listStatus(p)]
    return len([x for x in adlar if x.endswith(".parquet")]), "_SUCCESS" in adlar


if a.adim == "hazirla":
    beklenen = spark.read.parquet(KAYNAK).count() * a.kat
    print(f"beklenen satır: {beklenen:,}")
    yaz("delta")
    yaz("parquet")
elif a.adim == "yaz":
    yol = HEDEF[a.bicim]
    n0, b0 = dosyalar(yol)
    print(f"önce: klasörde {n0} .parquet dosyası" + ("" if a.bicim == "delta" else f" · _SUCCESS {'var' if b0 else 'yok'}"),
          flush=True)
    if not a.kendin_kes:
        t0 = time.time()

        def nobetci():                 # hedef klasörü izler; yazma diske dokunduğu an süreci öldürür
            p = spark._jvm.org.apache.hadoop.fs.Path(yol)
            fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
            while True:
                time.sleep(0.3)
                try:
                    adlar = [s.getPath().getName() for s in fs.listStatus(p)] if fs.exists(p) else []
                except Exception:
                    continue
                n = len([x for x in adlar if x.endswith(".parquet")])
                dokundu = (n > n0) if a.bicim == "delta" else (n != n0 or "_SUCCESS" not in adlar or "_temporary" in adlar)
                if dokundu:
                    time.sleep(1.0)    # yazma biraz ilerlesin
                    print(f"⚡ yazma {time.time() - t0:.1f} s sonra klasöre ulaştı (o an {n} .parquet dosyası) "
                          f"→ Spark süreci SIGKILL ile öldürülüyor (ani çökme)", flush=True)
                    time.sleep(0.5)            # yazı ekrana ulaşsın
                    os.kill(os.getppid(), signal.SIGKILL)      # sürücü JVM'i ani ölüm: kapanış kancaları çalışmaz
                    os._exit(137)
        threading.Thread(target=nobetci, daemon=True).start()
    print(f"▶ {a.bicim} üzerine yazma başladı"
          + (" · birkaç saniye sonra Ctrl+C ile KESİN" if a.kendin_kes else " · süreç yazma ortasında otomatik öldürülecek"),
          flush=True)
    yaz(a.bicim)
    print("⚠️  yazma kesilmeden bitti: --kat değerini büyütüp tekrar deneyin")
else:
    beklenen = spark.read.parquet(KAYNAK).count() * a.kat
    print(f"beklenen satır (sağlam bir sürüm): {beklenen:,}\n")
    print("── Delta ─────────────────────────────────────────")
    spark.sql(f"DESCRIBE HISTORY delta.`{HEDEF['delta']}`").select("version", "timestamp", "operation").show(truncate=False)
    n_delta = spark.read.format("delta").load(HEDEF["delta"]).count()
    n_dosya, _ = dosyalar(HEDEF["delta"])
    print(f"Delta okunan satır: {n_delta:,} → {'SAĞLAM ✅' if n_delta == beklenen else 'BOZUK ❌'}"
          f"   (klasörde {n_dosya} .parquet dosyası var; günlükte olmayanlar okunmaz)")
    print("\n── Çıplak Parquet ────────────────────────────────")
    n_dosya, basari = dosyalar(HEDEF["parquet"])
    print(f"klasörde {n_dosya} .parquet dosyası · _SUCCESS işareti: {'var' if basari else 'YOK'}")
    try:
        n_pq = spark.read.parquet(HEDEF["parquet"]).count()
        print(f"Parquet okunan satır: {n_pq:,} → {'SAĞLAM ✅' if n_pq == beklenen else 'EKSİK/BOZUK ❌'}")
    except Exception as e:
        print(f"Parquet okunamadı ❌: {str(e).splitlines()[0][:200]}")
spark.stop()
