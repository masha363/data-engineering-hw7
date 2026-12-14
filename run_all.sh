#!/bin/bash
cd "$(dirname "$0")"
source .venv/bin/activate
mkdir -p logs

if [ -e logs/run_decision_1.out ]; then
  echo "Поток уже запускался (есть logs/run_decision_1.out). Повторный запуск задвоит вакансии в топике."
  exit 1
fi
curl -s http://localhost:11434 > /dev/null || { echo "Ollama не запущена: brew services start ollama"; exit 1; }
docker ps --format '{{.Names}}' | grep -q '^kafka$' || { echo "Kafka не запущена: docker compose up -d"; exit 1; }
docker ps --format '{{.Names}}' | grep -q '^rustfs-hw6$' || { echo "RustFS не запущен: cd ../iceberg-hw && docker compose up -d"; exit 1; }

stamp() { date '+%H:%M:%S'; }
status() { tail -n 1 logs/run_monitor.out 2>/dev/null; }

cleanup() {
  kill -INT $DEC $SINK $MON 2>/dev/null
  pkill -f "lag.sh" 2>/dev/null
}
trap cleanup EXIT

python sink.py > logs/run_sink.out 2>&1 & SINK=$!
python monitor.py > logs/run_monitor.out 2>&1 & MON=$!
./lag.sh 30 > /dev/null 2>&1 &
python decision_service.py > logs/run_decision_1.out 2>&1 & DEC=$!
echo "$(stamp) сервисы запущены, ждём прогрев модели"
sleep 20

echo "$(stamp) отправляем вакансии"
python producer.py > logs/run_producer.out 2>&1
tail -n 1 logs/run_producer.out

until grep -q "offset=74 " logs/run_decision_1.out; do
  sleep 15
  echo "$(stamp) $(status)"
done

echo "$(stamp) обработано 75 вакансий, принудительно останавливаем сервис модели (kill -9)"
kill -9 $DEC
for i in 1 2 3 4; do
  sleep 30
  echo "$(stamp) сервис стоит: $(status)"
done

echo "$(stamp) запускаем сервис модели снова"
python decision_service.py > logs/run_decision_2.out 2>&1 & DEC=$!
sleep 20
grep "сохранённый offset" logs/run_decision_2.out
until grep -q "всего в таблице 150" logs/run_sink.out; do
  sleep 15
  echo "$(stamp) $(status)"
done

sleep 25
echo "$(stamp) все вакансии в Iceberg: $(status)"
cleanup
sleep 5
trap - EXIT

python verify.py | tee logs/verify.out
