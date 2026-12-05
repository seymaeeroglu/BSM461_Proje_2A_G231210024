#!/bin/bash
# Z11 kırılma deneyi: üretici yazarken Kafka'yı durdur, geri aç, ulaşmayan olayı say.
# kullanım: bash araclar/kirilma_kafka.sh <kesinti_sn> <cikti_klasoru> [akis_checkpoint_offsets_klasoru]
KES=${1:-60}; D=${2:-kanit/kirilma/kafka_60s}; CP=$3
mkdir -p "$D"
ofs() { docker exec bsm461-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 \
          --topic sensorler 2>/dev/null | awk -F: '{s+=$3} END{print s+0}'; }
zaman() { date '+%H:%M:%S'; }
ONCE=$(ofs); echo "$(zaman) başlangıç: sensorler konusundaki son offset toplamı $ONCE"
SURE=$((KES + 240))
docker compose exec -T araclar python araclar/uretici.py --grup G231210024 --sablon iot --hiz 200 \
  --sure $SURE > "$D/uretici.txt" 2>&1 &
URETICI=$!
echo "$(zaman) üretici başladı: 200 olay/s, $SURE s (günlük: $D/uretici.txt)"
sleep 60
echo "$(zaman) ⚡ Kafka DURDURULUYOR (docker stop bsm461-kafka)"; docker stop bsm461-kafka >/dev/null
sleep "$KES"
echo "$(zaman) Kafka yeniden başlatılıyor ($KES s kapalı kaldı)"; docker start bsm461-kafka >/dev/null
until docker exec bsm461-kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 \
      >/dev/null 2>&1; do sleep 2; done
echo "$(zaman) Kafka hazır"
wait $URETICI
echo "$(zaman) üretici bitti: $(grep 'toplam' "$D/uretici.txt" | tail -1)"
echo "$(zaman) akışın yetişmesi için 60 s bekleniyor"; sleep 60
SONRA=$(ofs)
GON=$(grep 'toplam' "$D/uretici.txt" | tail -1 | tr -cd '0-9')
ULA=$((SONRA - ONCE))
echo
echo "SONUÇ · Kafka $KES s kapalı"
echo "  üreticinin 'gönderdim' dediği olay     : $GON"
echo "  Kafka'ya gerçekten ulaşan ileti        : $ULA  (üretici olayların ~%0,2'sini bilerek iki kez yollar)"
echo "  ulaşmayan (kayıp)                      : $((GON - ULA))" | awk '{print} {if ($NF+0 <= 0) print "  → kayıp yok (eksi/sıfır fark = tekrar iletileri)"}'
awk -v g="$GON" -v u="$ULA" 'BEGIN{ if (g > u) printf "  → KAYIP ORANI %%%.2f · üretici hata vermedi (sessiz kayıp)\n", 100*(g-u)/g }'
echo "  üretici günlüğündeki bağlantı hatası satırı: $(grep -c 'FAIL\|refused\|resolve' "$D/uretici.txt")"
if [ -n "$CP" ]; then
  SON=$(ls "$CP" | grep -E '^[0-9]+$' | sort -n | tail -1)
  OKU=$(tail -1 "$CP/$SON" | tr -d '{}"' | tr ',' '\n' | awk -F: '{s+=$NF} END{print s+0}')
  echo "  akış işinin okuduğu son offset toplamı : $OKU (tetik $SON) · Kafka'daki: $SONRA · okunmayan: $((SONRA - OKU))"
fi
