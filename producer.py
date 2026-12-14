import json
import sys
import time

from confluent_kafka import Producer

from config import BATCH, BOOTSTRAP, TOPIC_VACANCIES, logger, now_iso

delay = float(sys.argv[1]) if len(sys.argv) > 1 else 0
log = logger("producer")
producer = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "acks": "all"})


def delivered(err, msg):
    if err:
        log.error("не доставлено vacancy_id=%s: %s", msg.key().decode(), err)
    else:
        log.info("offset=%d vacancy_id=%s", msg.offset(), msg.key().decode())


rows = [json.loads(line) for line in BATCH.open(encoding="utf-8")]
log.info("старт: %d вакансий в топик %s", len(rows), TOPIC_VACANCIES)
t0 = time.time()
for row in rows:
    message = {
        "vacancy_id": row["vacancy_id"],
        "name": row["name"],
        "description": row["description"],
        "experience": row["experience"],
        "sent_at": now_iso(),
    }
    producer.produce(
        TOPIC_VACANCIES,
        key=str(row["vacancy_id"]).encode(),
        value=json.dumps(message, ensure_ascii=False).encode(),
        on_delivery=delivered,
    )
    producer.poll(0)
    if delay:
        time.sleep(delay)

left = producer.flush(30)
log.info("готово: отправлено %d, не доставлено %d, %.1f с", len(rows) - left, left, time.time() - t0)
