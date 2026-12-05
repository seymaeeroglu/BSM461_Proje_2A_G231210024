# -*- coding: utf-8 -*-
"""ALARM SÜRESİ ÖLÇÜMÜ · MongoDB iot.alarm_gunlugu (grup G231210024)

Senaryo kartı: arıza başladıktan sonra uyarı en geç 600 s içinde gelmeli.
Akış hattı (is/akis_iot.py) her tetikte alarm veren pencereleri alarm_gunlugu'na yazar:
  uyari_suresi_s = yazılma anı − penceredeki ilk anormal ölçümün olay zamanı
Bir pencere için İLK yazılan alarm = kullanıcının uyarıyı ilk gördüğü an.

  docker compose exec araclar python araclar/alarm_olcum.py --ayar 30minutes_update | tee kanit/alarm_olcum.txt
"""
import argparse, statistics
from pymongo import MongoClient

ap = argparse.ArgumentParser()
ap.add_argument("--mongo", default="mongodb://mongo:27017")
ap.add_argument("--ayar", default="30minutes_update", help="akis_iot.py ayar etiketi (watermark_kip)")
ap.add_argument("--sinir", type=float, default=600, help="kart: uyarı süresi sınırı (s)")
a = ap.parse_args()

kol = MongoClient(a.mongo).iot.alarm_gunlugu
ilk = list(kol.aggregate([
    {"$match": {"ayar": a.ayar}},
    {"$sort": {"yazilma": 1}},
    {"$group": {"_id": {"sensor": "$sensor_id", "pencere": "$pencere_bas"},
                "model": {"$first": "$model"},
                "ilk_anormal": {"$first": "$ilk_anormal"},
                "ilk_yazilma": {"$first": "$yazilma"},
                "uyari_s": {"$first": "$uyari_suresi_s"},
                "anormal_ilk": {"$first": "$anormal"}, "olcum_ilk": {"$first": "$olcum"},
                "kac_guncelleme": {"$sum": 1}}},
    {"$sort": {"_id.pencere": 1, "_id.sensor": 1}}]))

print(f"ayar: {a.ayar} · alarm_gunlugu satırı: {kol.count_documents({'ayar': a.ayar}):,} · alarm veren pencere: {len(ilk)}")
if not ilk:
    print("alarm yok: akış arıza saatinde çalıştı mı? (bugünün arıza saati kanit/veri_tanima.txt)")
    raise SystemExit
print(f"\n{'pencere (UTC)':<17} {'sensör':<11} {'model':<7} {'ilk anormal (UTC)':<20} {'ilk uyarı (UTC)':<20} "
      f"{'süre s':>7} {'anormal/ölçüm':>14} {'güncelleme':>10}")
for r in ilk:
    print(f"{r['_id']['pencere']:%Y-%m-%d %H:%M} {r['_id']['sensor']:<11} {str(r['model']):<7} "
          f"{r['ilk_anormal']:%Y-%m-%d %H:%M:%S}  {r['ilk_yazilma']:%Y-%m-%d %H:%M:%S}  {r['uyari_s']:>7.1f} "
          f"{r['anormal_ilk']:>6}/{r['olcum_ilk']:<7} {r['kac_guncelleme']:>10}")

s = sorted(r["uyari_s"] for r in ilk)
yuzde = lambda p: s[min(len(s) - 1, max(0, int(round(p / 100 * len(s))) - 1))]
print(f"\nilk uyarı süresi ({len(s)} pencere): en kısa {s[0]:.1f} s · p50 {yuzde(50):.1f} s · p95 {yuzde(95):.1f} s"
      f" · en uzun {s[-1]:.1f} s · ortalama {statistics.mean(s):.1f} s")
print(f"sensörler: {', '.join(sorted({r['_id']['sensor'] for r in ilk}))}")
print(f"kart sınırı ≤ {a.sinir:.0f} s → {'KARŞILIYOR ✅' if s[-1] <= a.sinir else 'KARŞILAMIYOR ❌'} (en uzun süreye göre)")
