import csv
import sys
import time
from datetime import datetime

from confluent_kafka import Consumer, KafkaException, TopicPartition

from config import (ANSWERS_TABLE, BOOTSTRAP, GROUP_DECISION, GROUP_SINK, LOGS, TOPIC_ANSWERS, TOPIC_VACANCIES,
                    catalog)

interval = int(sys.argv[1]) if len(sys.argv) > 1 else 10


def client(group):
    return Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": group, "enable.auto.commit": False})


decision = client(GROUP_DECISION)
sink = client(GROUP_SINK)
cat = catalog()


def offsets(c, topic):
    tp = TopicPartition(topic, 0)
    end = c.get_watermark_offsets(tp, timeout=10)[1]
    committed = c.committed([tp], timeout=10)[0].offset
    committed = max(committed, 0)
    return end, committed


def iceberg_rows():
    try:
        snap = cat.load_table(ANSWERS_TABLE).current_snapshot()
    except Exception:
        return 0
    return int(snap.summary["total-records"]) if snap else 0


LOGS.mkdir(exist_ok=True)
path = LOGS / "monitor.csv"
new = not path.exists()
history = []
with path.open("a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    if new:
        w.writerow(["time", "vacancies_end", "decision_committed", "decision_lag", "answers_end",
                    "sink_committed", "sink_lag", "iceberg_rows", "lag_to_iceberg", "speed_per_min"])
    try:
        while True:
            try:
                v_end, v_done = offsets(decision, TOPIC_VACANCIES)
                a_end, a_done = offsets(sink, TOPIC_ANSWERS)
            except KafkaException as e:
                print("Kafka ещё не готова:", e)
                time.sleep(interval)
                continue
            rows = iceberg_rows()
            now = time.time()
            history.append((now, v_done))
            history = [h for h in history if now - h[0] <= 60]
            span = now - history[0][0]
            speed = (v_done - history[0][1]) / span * 60 if span > 0 else 0
            row = [datetime.now().isoformat(timespec="seconds"), v_end, v_done, v_end - v_done, a_end,
                   a_done, a_end - a_done, rows, v_end - rows, round(speed, 1)]
            w.writerow(row)
            f.flush()
            print(f"{row[0]}  вакансий {v_end}  прочитано {v_done}  LAG {v_end - v_done}  |  "
                  f"ответов {a_end}  в Iceberg {rows}  лаг до Iceberg {v_end - rows}  |  {speed:.1f} вак/мин")
            time.sleep(interval)
    except KeyboardInterrupt:
        pass
    finally:
        decision.close()
        sink.close()
