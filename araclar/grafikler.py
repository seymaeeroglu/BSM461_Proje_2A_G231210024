# -*- coding: utf-8 -*-
"""Z10 · TOPLU SORULARIN GRAFİKLERİ (grup G231210024 · şablon iot)

Toplu hattın temiz Parquet çıktısını (s3://islenmis/iot/) DuckDB ile küçültür, üç grafik çizer
ve her grafiğin altına konacak bulgu cümlesini ölçülen sayılarla yazar.

  toplu soru 1: Hangi sensör modeli daha sık anormal ölçüm veriyor?          → kanit/grafik-1-model.png
  toplu soru 2: Anormallik günün hangi saatinde yoğunlaşıyor, her gün aynı mı? → kanit/grafik-2-gun-saat.png
  ek          : Sensör başına veri kaybı (ortalamaya göre eksik ölçüm)          → kanit/grafik-3-kayip.png

  docker compose exec araclar python araclar/grafikler.py | tee kanit/grafikler.txt
"""
import argparse
import duckdb
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ap = argparse.ArgumentParser()
ap.add_argument("--parquet", default="s3://islenmis/iot/*/*.parquet")
ap.add_argument("--s3", default="s3:8333", help="DuckDB için S3 adresi (boş = yerel dosya)")
ap.add_argument("--cikti", default="kanit")
a = ap.parse_args()

c = duckdb.connect()
if a.s3:
    c.execute(f"INSTALL httpfs; LOAD httpfs; SET s3_endpoint='{a.s3}'; SET s3_use_ssl=false; SET s3_url_style='path'; "
              "SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1'")
c.execute(f"CREATE VIEW o AS SELECT * FROM read_parquet('{a.parquet}', hive_partitioning=true)")
plt.rcParams.update({"figure.dpi": 150, "font.size": 9, "axes.spines.top": False, "axes.spines.right": False})

# ── Grafik 1 · modele göre anormal oranı ──────────────────────────────────
m = c.execute("""SELECT model, count(*) n, sum(anormal::INT) an, 100.0 * sum(anormal::INT) / count(*) yuzde
                 FROM o GROUP BY model ORDER BY yuzde DESC""").fetchall()
fig, ax = plt.subplots(figsize=(6, 3.2))
renk = ["#c0392b" if r[0] == m[0][0] else "#7f8c8d" for r in m]
ax.bar([r[0] for r in m], [r[3] for r in m], color=renk)
for i, r in enumerate(m):
    ax.text(i, r[3], f"%{r[3]:.2f}", ha="center", va="bottom")
ax.set_ylabel("anormal ölçüm oranı (%)")
ax.set_title("Şekil 1 · Sensör modeline göre anormal ölçüm oranı (14 gün)")
fig.tight_layout()
fig.savefig(f"{a.cikti}/grafik-1-model.png")
digerleri = sum(r[2] for r in m[1:]) / sum(r[1] for r in m[1:]) * 100
print("Grafik 1 · modele göre anormal oranı")
for r in m:
    print(f"  {r[0]:<7} {r[1]:>9,} ölçüm · {r[2]:>6,} anormal · %{r[3]:.2f}")
print(f"  bulgu: {m[0][0]} modelinin anormal oranı %{m[0][3]:.2f}, diğer modellerin ortalaması %{digerleri:.2f} "
      f"(≈ {m[0][3] / digerleri:.1f} kat).\n")

# ── Grafik 2 · gün × saat anormallik ısı haritası ─────────────────────────
gs = c.execute("""SELECT tarih::VARCHAR, tr_saat, sum(anormal::INT) FROM o GROUP BY 1, 2 ORDER BY 1, 2""").fetchall()
gunler = sorted({r[0] for r in gs})
izgara = [[0] * 24 for _ in gunler]
for g, s, n in gs:
    izgara[gunler.index(g)][s] = n
fig, ax = plt.subplots(figsize=(7.5, 4))
im = ax.imshow(izgara, aspect="auto", cmap="Reds")
ax.set_yticks(range(len(gunler)), [g[5:] for g in gunler])
ax.set_xticks(range(0, 24, 2))
ax.set_xlabel("Türkiye saati")
ax.set_title("Şekil 2 · Gün ve saate göre anormal ölçüm sayısı")
fig.colorbar(im, ax=ax, label="anormal ölçüm")
fig.tight_layout()
fig.savefig(f"{a.cikti}/grafik-2-gun-saat.png")
print("Grafik 2 · her günün en yoğun saati")
tepe = []
for g, satir_ in zip(gunler, izgara):
    s = max(range(24), key=lambda i: satir_[i])
    diger = (sum(satir_) - satir_[s]) / 23
    tepe.append(s)
    print(f"  {g}  saat {s:02d}:00 · {satir_[s]} anormal (günün diğer saatleri ort. {diger:.0f})")
print(f"  bulgu: anormallik her gün tek bir saatte yoğunlaşıyor ve bu saat günden güne değişiyor "
      f"({len(set(tepe))} farklı saat / {len(gunler)} gün).\n")

# ── Grafik 3 · sensör başına veri kaybı ───────────────────────────────────
k = c.execute("""WITH s AS (SELECT sensor_id, count(*) n FROM o GROUP BY 1)
                 SELECT sensor_id, n, 100.0 * n / avg(n) OVER () FROM s ORDER BY n""").fetchall()
fig, ax = plt.subplots(figsize=(7.5, 3.2))
ax.bar(range(len(k)), [r[2] for r in k], color=["#c0392b" if r[2] < 95 else "#95a5a6" for r in k], width=1.0)
ax.axhline(100, color="black", lw=0.8, ls="--")
ax.set_xlabel("sensörler (ölçüm sayısına göre sıralı)")
ax.set_ylabel("ortalamaya göre ölçüm (%)")
ax.set_title("Şekil 3 · Sensör başına ölçüm sayısı (kırmızı: ortalamanın %95'inden az)")
fig.tight_layout()
fig.savefig(f"{a.cikti}/grafik-3-kayip.png")
az = [r for r in k if r[2] < 95]
print("Grafik 3 · eksik ölçüm gönderen sensörler (ortalamanın %95'inden az)")
for r in az[:12]:
    print(f"  {r[0]}  {r[1]:,} ölçüm · ortalamanın %{r[2]:.1f}'i")
print(f"  bulgu: {len(az)} sensör ortalamanın %95'inden az ölçüm gönderiyor; en kötüsü {az[0][0]} "
      f"(%{az[0][2]:.1f}).\n" if az else "  bulgu: eksik ölçüm gönderen sensör yok.\n")
print(f"✓ grafikler {a.cikti}/grafik-*.png")
