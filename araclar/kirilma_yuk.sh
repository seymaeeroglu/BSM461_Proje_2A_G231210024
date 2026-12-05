#!/bin/bash
# Z11 tepe yük deneyi: üretici hızını kademe kademe artır, akış işinin geride kalmasını (lag) ölç.
# kullanım: bash araclar/kirilma_yuk.sh <akis_checkpoint_offsets_klasoru> [kademe_sn]
CP=$1; K=${2:-60}; D=kanit/kirilma/yuk; mkdir -p "$D"
ofs() { docker exec bsm461-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 \
          --topic sensorler 2>/dev/null | awk -F: '{s+=$3} END{print s+0}'; }
oku() { S=$(ls "$CP" 2>/dev/null | grep -E '^[0-9]+$' | sort -n | tail -1)
        if [ -z "$S" ]; then echo 0; else tail -1 "$CP/$S" | tr -d '{}"' | tr ',' '\n' | awk -F: '{s+=$NF} END{print s+0}'; fi; }
satir() { K2=$(ofs); O=$(oku); T2=$(date +%s); DT=$((T2 - T1)); [ $DT -lt 1 ] && DT=1
          printf "%8s %8s %10s %12s %12s %12s %9s\n" "$(date +%H:%M:%S)" "$1" "$(( (K2 - K1) / DT ))" "$K2" "$O" \
                 "$((K2 - O))" "$(awk -v l=$((K2 - O)) -v h="$1" 'BEGIN{ if (h > 0) printf "%.0f", l / h; else print "-" }')"
          K1=$K2; T1=$T2; LAG=$((K2 - O)); }
echo "Z11 tepe yük · kart: ortalama 60.000 olay/s, tepe 4x = 240.000 olay/s · kademe $K s"
printf "%8s %8s %10s %12s %12s %12s %9s\n" saat hedef/s gelen/s kafka_son akis_okudu geride_ileti geride_s
K1=$(ofs); T1=$(date +%s)
for H in 2000 10000 30000 60000; do
  BAS=$(date +%s)
  docker compose exec -T araclar python araclar/uretici.py --grup G231210024 --sablon iot --hiz $H --sure $K \
    > "$D/uretici_$H.txt" 2>&1 &
  P=$!
  while kill -0 $P 2>/dev/null; do sleep 10; satir $H; done
  echo "  kademe $H/s bitti: $(grep 'toplam' "$D/uretici_$H.txt" | tail -1) · $(( $(date +%s) - BAS )) s sürdü · $(grep -c 'BufferError\|Queue full' "$D/uretici_$H.txt") kuyruk-dolu hatası"
done
echo "üretici durdu; akışın yetişmesi bekleniyor (en fazla 10 dk)"
for i in $(seq 60); do sleep 10; satir 0; [ "$LAG" -le 0 ] && break; done
echo "geride kalan ileti: $LAG"
