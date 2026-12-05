# -*- coding: utf-8 -*-
"""Z8 · YENİDEN BAŞLATMA DENEYİ · karşılaştırma (grup G231210024)
referans iş hiç durmaz → iot.pencereler_ref · deney işi yarıda öldürülür, aynı checkpoint ile yeniden başlar → iot.pencereler_yb
  docker compose exec araclar python araclar/yeniden_baslatma.py | tee kanit/yeniden_baslatma.txt
"""
import argparse
from pymongo import MongoClient

ap = argparse.ArgumentParser()
ap.add_argument("--mongo", default="mongodb://mongo:27017")
ap.add_argument("--ref", default="pencereler_ref")
ap.add_argument("--deney", default="pencereler_yb")
a = ap.parse_args()

db = MongoClient(a.mongo).iot
ref = {d["_id"]: d["olcum"] for d in db[a.ref].find({}, {"olcum": 1})}
dny = {d["_id"]: d["olcum"] for d in db[a.deney].find({}, {"olcum": 1})}
if not ref or not dny:
    raise SystemExit(f"koleksiyon boş: {a.ref}={len(ref)} · {a.deney}={len(dny)} — iki akış işi de çalıştı mı?")

ortak = ref.keys() & dny.keys()
yalniz_ref = ref.keys() - dny.keys()
yalniz_dny = dny.keys() - ref.keys()
eksik = {k: ref[k] - dny[k] for k in ortak if dny[k] < ref[k]}
fazla = {k: dny[k] - ref[k] for k in ortak if dny[k] > ref[k]}

print(f"pencere (sensör × 5 dk) sayısı : referans {len(ref):,} · deney {len(dny):,} · ortak {len(ortak):,}")
print(f"toplam ölçüm                    : referans {sum(ref.values()):,} · deney {sum(dny.values()):,}"
      f" · fark {sum(dny.values()) - sum(ref.values()):+,}")
print(f"yalnız referansta olan pencere  : {len(yalniz_ref)}   (deneyde KAYIP pencere)")
print(f"yalnız deneyde olan pencere     : {len(yalniz_dny)}")
print(f"deneyde EKSİK sayılan pencere   : {len(eksik)}  (toplam {sum(eksik.values())} ölçüm)")
print(f"deneyde FAZLA sayılan pencere   : {len(fazla)}  (toplam {sum(fazla.values())} ölçüm · çift sayım)")
for ad, s in (("eksik", eksik), ("fazla", fazla)):
    for k in sorted(s)[:5]:
        print(f"   örnek {ad}: {k}  referans {ref[k]} · deney {dny[k]}")
tamam = not (yalniz_ref or yalniz_dny or eksik or fazla)
print(f"\nsonuç: {'yeniden başlatmada KAYIP YOK, ÇİFT SAYIM YOK ✅' if tamam else 'fark var ❌ (yukarıdaki örneklere bakın)'}")
