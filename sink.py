import json

import pyarrow as pa
from confluent_kafka import Consumer
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from config import ANSWERS_TABLE, BOOTSTRAP, GROUP_SINK, TOPIC_ANSWERS, catalog, logger

SCHEMA = Schema(
    NestedField(1, "vacancy_id", LongType(), required=False),
    NestedField(2, "grade", StringType(), required=False),
    NestedField(3, "work_format", StringType(), required=False),
    NestedField(4, "model", StringType(), required=False),
    NestedField(5, "answered_at", StringType(), required=False),
)
ARROW = pa.schema([
    ("vacancy_id", pa.int64()),
    ("grade", pa.string()),
    ("work_format", pa.string()),
    ("model", pa.string()),
    ("answered_at", pa.string()),
])

log = logger("sink")
cat = catalog()
cat.create_namespace_if_not_exists("stream")
table = cat.create_table_if_not_exists(ANSWERS_TABLE, schema=SCHEMA)
seen = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
log.info("старт: таблица lake.%s, уже записано %d", ANSWERS_TABLE, len(seen))

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP_SINK,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
consumer.subscribe([TOPIC_ANSWERS])

try:
    while True:
        messages = consumer.consume(num_messages=10, timeout=5)
        batch = []
        ids = set()
        for msg in messages:
            if msg.error():
                log.warning("ошибка Kafka: %s", msg.error())
                continue
            answer = json.loads(msg.value())
            vid = answer["vacancy_id"]
            if vid in seen or vid in ids:
                log.warning("дубль vacancy_id=%d (offset=%d) пропущен", vid, msg.offset())
                continue
            ids.add(vid)
            batch.append({k: answer.get(k) for k in ARROW.names})
        if batch:
            table.append(pa.Table.from_pylist(batch, schema=ARROW))
            seen |= ids
            log.info("записано %d (offsets %d–%d), всего в таблице %d",
                     len(batch), messages[0].offset(), messages[-1].offset(), len(seen))
        if messages:
            consumer.commit(asynchronous=False)
except KeyboardInterrupt:
    log.info("остановлен, в таблице %d", len(seen))
finally:
    consumer.close()
