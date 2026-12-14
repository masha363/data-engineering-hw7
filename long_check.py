import json
import re

import pandas as pd

from config import BATCH, CHUNK_OVERLAP, CHUNK_SIZE, DATA, MODEL, NUM_CTX, RESULTS, logger
from llm import chunks, clean, format_chunks, format_whole, warmup

KEYWORDS = re.compile(r".{0,40}(удал[её]нн?|дистанц|remote|гибрид|офис|из дома|home).{0,40}", re.IGNORECASE)

log = logger("long_check")
rows = [json.loads(line) for line in BATCH.open(encoding="utf-8")]
longest = sorted(rows, key=lambda r: len(r["description"]), reverse=True)[:20]
truth_path = DATA / "long_truth.csv"
truth = pd.read_csv(truth_path).set_index("vacancy_id")["truth"].to_dict() if truth_path.exists() else {}
log.info("модель %s, num_ctx %d, чанк %d символов, перекрытие %d", MODEL, NUM_CTX, CHUNK_SIZE, CHUNK_OVERLAP)
warmup()

out = []
for i, v in enumerate(longest, 1):
    whole, quote, tokens, t_whole = format_whole(v)
    chunked, parts, quotes, t_chunks = format_chunks(v)
    text = clean(v["description"])
    right = truth.get(v["vacancy_id"])
    out.append({
        "vacancy_id": v["vacancy_id"],
        "name": v["name"],
        "chars": len(text),
        "prompt_tokens": tokens,
        "n_chunks": len(chunks(text)),
        "truth": right,
        "whole": whole,
        "chunks": chunked,
        "ok_whole": whole == right,
        "ok_chunks": chunked == right,
        "changed": whole != chunked,
        "chunk_answers": ", ".join(parts),
        "t_whole": round(t_whole, 2),
        "t_chunks": round(t_chunks, 2),
        "quote_whole": quote,
        "quotes_chunks": " | ".join(quotes),
        "hints": " | ".join(m.group(0).strip() for m in KEYWORDS.finditer(text)),
    })
    log.info("%d/20 id=%s %d симв.: правильно=%s, целиком=%s (%.1f с), по частям=%s (%.1f с) [%s]",
             i, v["vacancy_id"], len(text), right, whole, t_whole, chunked, t_chunks, ", ".join(parts))

df = pd.DataFrame(out)
RESULTS.mkdir(exist_ok=True)
slug = re.sub(r"[^\w.]+", "_", MODEL)
df.to_csv(RESULTS / f"long_check_{slug}.csv", index=False)

summary = {
    "model": MODEL,
    "vacancies": len(df),
    "changed": int(df["changed"].sum()),
    "correct_whole": int(df["ok_whole"].sum()),
    "correct_chunks": int(df["ok_chunks"].sum()),
    "t_whole_total": round(df["t_whole"].sum(), 1),
    "t_chunks_total": round(df["t_chunks"].sum(), 1),
    "t_whole_mean": round(df["t_whole"].mean(), 2),
    "t_chunks_mean": round(df["t_chunks"].mean(), 2),
    "time_ratio": round(df["t_chunks"].sum() / df["t_whole"].sum(), 2),
    "truth": df["truth"].value_counts().to_dict(),
    "whole": df["whole"].value_counts().to_dict(),
    "chunks": df["chunks"].value_counts().to_dict(),
    "max_prompt_tokens": int(df["prompt_tokens"].max()),
    "num_ctx": NUM_CTX,
}
(RESULTS / f"long_check_{slug}.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
log.info("верно: целиком %d/20, по частям %d/20; ответ изменился в %d; время выросло в %.2f раза",
         summary["correct_whole"], summary["correct_chunks"], summary["changed"], summary["time_ratio"])
print(json.dumps(summary, ensure_ascii=False, indent=2))
