import json

import pandas as pd
from confluent_kafka import Consumer, TopicPartition

from config import (ANSWER_COLUMNS, ANSWERS_TABLE, BATCH, BOOTSTRAP, FORMATS, GRADES, RESULTS, TOPIC_ANSWERS,
                    TOPIC_VACANCIES, catalog)

sent = [json.loads(line)["vacancy_id"] for line in BATCH.open(encoding="utf-8")]
df = catalog().load_table(ANSWERS_TABLE).scan().to_pandas()

c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "verify"})
in_topic = {t: c.get_watermark_offsets(TopicPartition(t, 0), timeout=10)[1] for t in (TOPIC_VACANCIES, TOPIC_ANSWERS)}
c.close()

dups = df[df["vacancy_id"].duplicated(keep=False)].sort_values("vacancy_id")
missing = sorted(set(sent) - set(df["vacancy_id"]))
extra = sorted(set(df["vacancy_id"]) - set(sent))

t = pd.to_datetime(df["answered_at"]).sort_values()
gaps = t.diff().dt.total_seconds().dropna()
active = gaps[gaps < 120]
summary = {
    "sent_to_kafka": len(sent),
    "messages_in_vacancies": in_topic[TOPIC_VACANCIES],
    "messages_in_answers": in_topic[TOPIC_ANSWERS],
    "rows_in_iceberg": len(df),
    "unique_vacancy_id": int(df["vacancy_id"].nunique()),
    "duplicates": int(len(dups)),
    "missing": missing,
    "extra": extra,
    "bad_grade": int((~df["grade"].isin(GRADES)).sum()),
    "bad_format": int((~df["work_format"].isin(FORMATS)).sum()),
    "first_answer": str(t.iloc[0]),
    "last_answer": str(t.iloc[-1]),
    "speed_total_per_min": round((len(t) - 1) / (t.iloc[-1] - t.iloc[0]).total_seconds() * 60, 2),
    "speed_active_per_min": round(len(active) / active.sum() * 60, 2),
    "pauses_over_2_min": [f"{t.iloc[i]} -> {t.iloc[i + 1]}" for i in range(len(t) - 1) if gaps.iloc[i] >= 120],
    "grade": df["grade"].value_counts().to_dict(),
    "work_format": df["work_format"].value_counts().to_dict(),
    "model": df["model"].unique().tolist(),
}

RESULTS.mkdir(exist_ok=True)
df[ANSWER_COLUMNS].sort_values("answered_at").to_csv(RESULTS / "answers.csv", index=False)
(RESULTS / "verify.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")

print(json.dumps(summary, ensure_ascii=False, indent=2))
ok = len(df) == len(sent) and not len(dups) and not missing and not extra
print("ПРОВЕРКА ПРОЙДЕНА" if ok else "ЕСТЬ ПРОБЛЕМЫ")
if len(dups):
    print(dups.to_string(index=False))
print("ответы выгружены в", RESULTS / "answers.csv")
