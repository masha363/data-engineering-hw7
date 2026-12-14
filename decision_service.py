import json
import time

from confluent_kafka import Consumer, Producer

from config import (BOOTSTRAP, CHUNKING, GROUP_DECISION, MODEL, SLEEP, TOPIC_ANSWERS, TOPIC_VACANCIES,
                    logger, now_iso)
from llm import grade, warmup, work_format

log = logger("decision")

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP_DECISION,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "max.poll.interval.ms": 900000,
})
producer = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "acks": "all"})


def on_assign(c, partitions):
    for p in c.committed(partitions, timeout=10):
        where = p.offset if p.offset >= 0 else "нет (читаем с начала)"
        log.info("назначена партиция %s[%d], сохранённый offset группы: %s", p.topic, p.partition, where)


log.info("старт: группа %s, модель %s, нарезка на чанки %s, пауза %.1f с", GROUP_DECISION, MODEL, CHUNKING, SLEEP)
warmup()
consumer.subscribe([TOPIC_VACANCIES], on_assign=on_assign)

done = 0
t_start = None
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log.warning("ошибка Kafka: %s", msg.error())
            continue
        t_start = t_start or time.time()
        t0 = time.time()
        vacancy = json.loads(msg.value())
        answer = {
            "vacancy_id": vacancy["vacancy_id"],
            "grade": grade(vacancy),
            "work_format": work_format(vacancy, CHUNKING),
            "model": MODEL,
            "answered_at": now_iso(),
        }
        if SLEEP:
            time.sleep(SLEEP)
        producer.produce(TOPIC_ANSWERS, key=str(answer["vacancy_id"]).encode(),
                         value=json.dumps(answer, ensure_ascii=False).encode())
        producer.flush(30)
        consumer.commit(message=msg, asynchronous=False)
        done += 1
        speed = done / (time.time() - t_start) * 60
        log.info("offset=%d vacancy_id=%d grade=%s format=%s %.1f с | за запуск %d, %.1f вак/мин",
                 msg.offset(), answer["vacancy_id"], answer["grade"], answer["work_format"],
                 time.time() - t0, done, speed)
except KeyboardInterrupt:
    log.info("остановлен вручную, обработано за запуск %d", done)
finally:
    consumer.close()
