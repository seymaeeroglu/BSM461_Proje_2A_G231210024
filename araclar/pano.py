# -*- coding: utf-8 -*-
"""Z9 · SENSÖR SAĞLIĞI PANOSU · MongoDB'deki akış sonuçlarından (grup G231210024)

Veri kaynağı: akış hattının (is/akis_iot.py) her 10 saniyede güncellediği iot.pencereler koleksiyonu.
Pano üç parça gösterir:
  1) son 1 saatte sensör × 5 dk pencere ısı haritası (en yüksek titreşim)
  2) son 1 saatte alarm veren sensörler ve pencereleri
  3) susan sensörler: son 15 dakikada hiç penceresi olmayanlar
--dongu N verilirse her N saniyede yeniden çizer (tarayıcıda ya da Önizleme'de açık tutun).

  docker compose exec araclar python araclar/pano.py                     # bir kez → kanit/pano.png
  docker compose exec araclar python araclar/pano.py --dongu 30          # 30 sn'de bir güncelle
"""
import argparse, time
from datetime import datetime, timedelta, timezone
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pymongo import MongoClient

ap = argparse.ArgumentParser()
ap.add_argument("--mongo", default="mongodb://mongo:27017")
ap.add_argument("--koleksiyon", default="pencereler")
ap.add_argument("--saat", type=float, default=1.0, help="kaç saatlik geçmiş gösterilsin")
ap.add_argument("--dongu", type=int, default=0, help="kaç saniyede bir yeniden çizilsin (0 = bir kez)")
ap.add_argument("--cikti", default="kanit/pano.png")
a = ap.parse_args()
kol = MongoClient(a.mongo).iot[a.koleksiyon]
TUM = [f"sensor-{i:03d}" for i in range(1, 201)]


def ciz():
    son = kol.find_one(sort=[("pencere_bas", -1)])
    if not son:
        print("koleksiyon boş: akış hattı çalışıyor mu?")
        return
    bit = son["pencere_bas"]                                        # en son pencere (UTC)
    bas = bit - timedelta(hours=a.saat) + timedelta(minutes=5)
    belgeler = list(kol.find({"pencere_bas": {"$gte": bas}},
                             {"sensor_id": 1, "pencere_bas": 1, "max_titresim": 1, "alarm": 1, "anormal": 1, "olcum": 1}))
    pencereler = sorted({d["pencere_bas"] for d in belgeler})
    sutun = {p: i for i, p in enumerate(pencereler)}
    satir = {s: i for i, s in enumerate(TUM)}
    izgara = [[float("nan")] * len(pencereler) for _ in TUM]
    for d in belgeler:
        izgara[satir[d["sensor_id"]]][sutun[d["pencere_bas"]]] = d.get("max_titresim") or 0
    alarmlar = sorted({(d["sensor_id"], d["pencere_bas"]) for d in belgeler if d.get("alarm")})
    son15 = {d["sensor_id"] for d in belgeler if d["pencere_bas"] >= bit - timedelta(minutes=10)}
    susan = [s for s in TUM if s not in son15]

    fig = plt.figure(figsize=(11, 7), dpi=120)
    g = fig.add_gridspec(1, 2, width_ratios=[3, 1.3])
    ax = fig.add_subplot(g[0])
    im = ax.imshow(izgara, aspect="auto", cmap="RdYlGn_r", vmin=0, vmax=2.0, interpolation="nearest")
    ax.set_xticks(range(len(pencereler)), [(p + timedelta(hours=3)).strftime("%H:%M") for p in pencereler], rotation=90)
    ax.set_yticks(range(0, 200, 10), [TUM[i] for i in range(0, 200, 10)], fontsize=6)
    ax.set_xlabel("5 dk pencere (Türkiye saati)")
    ax.set_title("En yüksek titreşim (sensör × pencere) · kırmızı = anormal (>1,0)")
    fig.colorbar(im, ax=ax, fraction=0.03, label="max titreşim")
    ax2 = fig.add_subplot(g[1])
    ax2.axis("off")
    simdi = datetime.now(timezone.utc) + timedelta(hours=3)
    metin = [f"Güncellendi: {simdi:%d.%m %H:%M:%S}", f"Kaynak: MongoDB iot.{a.koleksiyon}", "",
             f"ALARM ({len(alarmlar)} pencere, son {a.saat:g} saat)"]
    for s, p in alarmlar[-18:]:
        metin.append(f"  {s}  {(p + timedelta(hours=3)):%H:%M}")
    metin += ["", f"SUSAN SENSÖR (son 15 dk veri yok): {len(susan)}"]
    metin += [f"  {s}" for s in susan[:10]]
    ax2.text(0, 1, "\n".join(metin), va="top", family="monospace", fontsize=8)
    fig.suptitle("IoT sensör sağlığı panosu · G231210024", fontsize=12)
    fig.tight_layout()
    fig.savefig(a.cikti)
    plt.close(fig)
    print(f"{simdi:%H:%M:%S} · {len(belgeler)} pencere · {len(alarmlar)} alarm · {len(susan)} susan sensör → {a.cikti}",
          flush=True)


ciz()
while a.dongu:
    time.sleep(a.dongu)
    ciz()
