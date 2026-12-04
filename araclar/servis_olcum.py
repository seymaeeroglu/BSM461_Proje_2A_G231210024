# -*- coding: utf-8 -*-
"""SERVİS DEPOSU ÖLÇÜMÜ · MongoDB (grup G231210024)

Senaryo kartı: servis sorgusu p99 en fazla 50 ms.
Servis sorgusu: "bir sensörün son 1 saatlik 5 dakikalık özetleri" (panoda bir sensöre tıklanınca açılan ekran).

1) Toplu hattın Parquet'inden 14 günlük 5 dk'lık pencere özetlerini MongoDB'ye yükler
   (iot.pencereler_gecmis · 200 sensör × 14 gün × 288 pencere ≈ 800.000 belge)
2) Aynı sorguyu rastgele sensörlerle N kez çalıştırır: önce İNDEKSSİZ, sonra (sensor_id, pencere_bas) İNDEKSLİ
3) p50 / p95 / p99 / en kötü süreyi ve sorgu planını (COLLSCAN mı IXSCAN mı, kaç belge tarandı) yazar

  docker compose exec araclar python araclar/servis_olcum.py | tee kanit/servis_olcum.txt
"""
import argparse, random, statistics, time
import duckdb
from pymongo import MongoClient, ASCENDING, DESCENDING

ap = argparse.ArgumentParser()
ap.add_argument("--mongo", default="mongodb://mongo:27017")
ap.add_argument("--parquet", default="s3://islenmis/iot/*/*.parquet")
ap.add_argument("--s3", default="s3:8333", help="DuckDB için S3 adresi (boş = yerel dosya)")
ap.add_argument("--n", type=int, default=1000, help="her durumda kaç sorgu")
ap.add_argument("--yukleme-atla", action="store_true", help="koleksiyon zaten doluysa yeniden yükleme")
a = ap.parse_args()

db = MongoClient(a.mongo).iot
kol = db.pencereler_gecmis


def baslik(m):
    print("\n" + "═" * 70 + f"\n{m}\n" + "═" * 70, flush=True)


# ── 1. Yükle ──────────────────────────────────────────────────────────────
if not a.yukleme_atla:
    baslik("1) YÜKLEME · Parquet → 5 dk pencere özetleri → MongoDB")
    c = duckdb.connect()
    if a.s3:
        c.execute(f"INSTALL httpfs; LOAD httpfs; SET s3_endpoint='{a.s3}'; SET s3_use_ssl=false; SET s3_url_style='path'; "
                  "SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1'")
    t0 = time.time()
    satirlar = c.execute(f"""
        SELECT sensor_id, any_value(model) AS model, time_bucket(INTERVAL 5 MINUTE, olay_zamani) AS pencere_bas,
               count(*) AS olcum, round(avg(sicaklik), 2) AS ort_sicaklik, max(sicaklik) AS max_sicaklik,
               max(titresim) AS max_titresim, sum(CASE WHEN anormal THEN 1 ELSE 0 END) AS anormal
        FROM read_parquet('{a.parquet}', hive_partitioning=true)
        GROUP BY sensor_id, pencere_bas""").fetchall()
    print(f"özet satırı: {len(satirlar):,}   (DuckDB {time.time()-t0:.1f} s)")
    kol.drop()
    t0 = time.time()
    belgeler = [{"_id": f"{r[0]}|{r[2]:%Y-%m-%dT%H:%M}", "sensor_id": r[0], "model": r[1], "pencere_bas": r[2],
                 "olcum": r[3], "ort_sicaklik": r[4], "max_sicaklik": r[5], "max_titresim": r[6], "anormal": int(r[7]),
                 "alarm": r[7] >= 3 and r[7] / r[3] >= 0.10} for r in satirlar]
    for i in range(0, len(belgeler), 20_000):
        kol.insert_many(belgeler[i:i + 20_000], ordered=False)
    print(f"MongoDB'ye yazıldı: {kol.count_documents({}):,} belge   ({time.time()-t0:.1f} s)")

sensorler = kol.distinct("sensor_id")
en_son = kol.find_one(sort=[("pencere_bas", DESCENDING)])["pencere_bas"]
stats = db.command("collstats", "pencereler_gecmis")
print(f"koleksiyon: {stats['count']:,} belge · veri {stats['size']/1e6:.1f} MB · {len(sensorler)} sensör · son pencere {en_son}")


# ── 2. Ölç ────────────────────────────────────────────────────────────────
def sorgu(sensor):
    # bir sensörün en son 12 penceresi (= son 1 saat)
    return list(kol.find({"sensor_id": sensor}).sort("pencere_bas", DESCENDING).limit(12))


def olc(etiket):
    rnd = random.Random(42)                       # her durumda aynı sensör sırası
    for s in rnd.sample(sensorler, 10):           # ısınma (ölçüme katılmaz)
        sorgu(s)
    sureler = []
    for _ in range(a.n):
        s = rnd.choice(sensorler)
        t = time.perf_counter()
        sonuc = sorgu(s)
        sureler.append((time.perf_counter() - t) * 1000)
        assert len(sonuc) == 12
    sureler.sort()
    yuzde = lambda p: sureler[min(len(sureler) - 1, int(round(p / 100 * len(sureler))) - 1)]
    plan = kol.find({"sensor_id": sensorler[0]}).sort("pencere_bas", DESCENDING).limit(12).explain()
    es = plan["executionStats"]
    asama = plan["queryPlanner"]["winningPlan"]
    asamalar = []
    while asama:
        asamalar.append(asama["stage"])
        asama = asama.get("inputStage")
    print(f"\n[{etiket}]  {a.n} sorgu")
    print(f"  p50 {yuzde(50):7.2f} ms · p95 {yuzde(95):7.2f} ms · p99 {yuzde(99):7.2f} ms · en kötü {sureler[-1]:7.2f} ms"
          f" · ortalama {statistics.mean(sureler):.2f} ms")
    print(f"  plan: {' ← '.join(asamalar)} · taranan belge {es['totalDocsExamined']:,} · taranan indeks anahtarı "
          f"{es['totalKeysExamined']:,} · dönen {es['nReturned']}")
    print(f"  kart sınırı p99 ≤ 50 ms → {'KARŞILIYOR ✅' if yuzde(99) <= 50 else 'KARŞILAMIYOR ❌'}")
    return yuzde(99)


baslik("2) SERVİS SORGUSU · bir sensörün son 1 saati (12 pencere)")
kol.drop_indexes()                                 # yalnızca _id kalır
p99_yok = olc("İNDEKSSİZ")
t0 = time.time()
kol.create_index([("sensor_id", ASCENDING), ("pencere_bas", DESCENDING)], name="sensor_zaman")
print(f"\nindeks oluşturuldu: (sensor_id, pencere_bas)   ({time.time()-t0:.1f} s)")
p99_var = olc("İNDEKSLİ")

baslik("3) ÖZET")
print(f"p99 indekssiz {p99_yok:.2f} ms → indeksli {p99_var:.2f} ms   (yaklaşık {p99_yok / p99_var:.0f} kat)")
