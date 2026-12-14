import json
import sys

from config import BATCH, DATA, catalog

N = int(sys.argv[1]) if len(sys.argv) > 1 else 150

silver = catalog().load_table("silver.vacancies")
df = silver.scan(selected_fields=("vacancy_id", "published_at", "name", "experience", "description")).to_pandas()
print("вакансий в silver:", len(df))

df = df.sort_values(["published_at", "vacancy_id"], ascending=[False, False])
unique = df.drop_duplicates(subset="description", keep="first")
print("после удаления одинаковых описаний:", len(unique))

batch = unique.head(N)
DATA.mkdir(exist_ok=True)
with BATCH.open("w", encoding="utf-8") as f:
    for row in batch.itertuples(index=False):
        f.write(json.dumps({
            "vacancy_id": int(row.vacancy_id),
            "published_at": str(row.published_at),
            "name": row.name,
            "experience": row.experience,
            "description": row.description or "",
        }, ensure_ascii=False) + "\n")

lengths = batch["description"].fillna("").str.len()
print(f"в батче: {len(batch)} вакансий, даты {batch['published_at'].min()} – {batch['published_at'].max()}")
print(f"длина описания: медиана {int(lengths.median())}, максимум {lengths.max()} символов")
print("первые 5:")
print(batch[["vacancy_id", "published_at", "name"]].head().to_string(index=False))
print("сохранено в", BATCH)
