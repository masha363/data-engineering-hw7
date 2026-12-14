import html
import json
import re
import time

import requests

from config import CHUNK_OVERLAP, CHUNK_SIZE, FORMATS, GRADES, MODEL, NUM_CTX, OLLAMA

GRADE_PROMPT = """Ты классифицируешь IT-вакансии. Определи грейд специалиста, которого ищет работодатель.
junior — начинающий специалист, опыт до 1 года, работает под присмотром;
middle — опыт 1–3 года, самостоятельно решает типовые задачи;
senior — опыт от 3 лет, решает сложные задачи, эксперт;
lead — руководит командой, направлением или другими аналитиками.

Название: {name}
Требуемый опыт: {experience}
Описание: {text}

Ответь одним словом: junior, middle, senior или lead."""

FORMAT_PROMPT = """Найди во фрагменте вакансии фразу о том, где работает сотрудник: в офисе, из дома или совмещая.

Верни JSON:
quote — эта фраза дословно, как в тексте; пустая строка, если такой фразы нет;
answer — формат работы.

Правила для answer:
удалённо — можно работать полностью из дома или дистанционно, даже если офис тоже есть или в него можно приходить по желанию;
гибрид — часть времени нужно работать в офисе: гибридный график, обязательные встречи в офисе;
офис — сказано только про работу в офисе, а про удалённую работу ничего нет или она запрещена;
не указано — во фрагменте нет фразы о месте работы.
Офисы компании в её описании («офисы в 10 странах», «мид-офис», «MS Office») — это не формат работы.

Примеры:
«Офис в 5 минутах от метро, ДМС» → офис
«Работа удалённая, из любой точки РФ» → удалённо
«Гибридный график: 3 дня в офисе, 2 из дома» → гибрид
«Можно работать удалённо или в нашем офисе» → удалённо
«Опыт работы с SQL от 2 лет» → не указано

Фрагмент: {text}"""

FORMAT_SCHEMA = {
    "type": "object",
    "properties": {"quote": {"type": "string"}, "answer": {"type": "string", "enum": FORMATS}},
    "required": ["quote", "answer"],
}


def clean(text):
    text = html.unescape(re.sub(r"<[^>]+>", " ", text or ""))
    return re.sub(r"\s+", " ", text).strip()


def norm(text):
    return re.sub(r"[^\w]+", " ", text.lower().replace("ё", "е")).strip()


def chunks(text, size=CHUNK_SIZE, overlap=CHUNK_OVERLAP):
    if len(text) <= size:
        return [text]
    parts = []
    start = 0
    while start < len(text):
        parts.append(text[start:start + size])
        if start + size >= len(text):
            break
        start += size - overlap
    return parts


def call(prompt, schema):
    r = requests.post(
        f"{OLLAMA}/api/chat",
        json={
            "model": MODEL,
            "messages": [{"role": "user", "content": prompt}],
            "format": schema,
            "stream": False,
            "options": {"temperature": 0, "num_ctx": NUM_CTX, "num_predict": 200},
        },
        timeout=600,
    )
    r.raise_for_status()
    body = r.json()
    try:
        data = json.loads(body["message"]["content"])
    except (json.JSONDecodeError, KeyError, TypeError):
        data = {}
    return data, body.get("prompt_eval_count", 0)


def ask_format(text):
    data, tokens = call(FORMAT_PROMPT.format(text=text), FORMAT_SCHEMA)
    quote = str(data.get("quote") or "").strip()
    answer = data.get("answer")
    if answer not in FORMATS or not norm(quote) or norm(quote) not in norm(text):
        answer = "не указано"
    return answer, quote, tokens


def combine_formats(answers):
    for option in ("удалённо", "гибрид", "офис"):
        if option in answers:
            return option
    return "не указано"


def grade(vacancy):
    text = clean(vacancy["description"])[:CHUNK_SIZE * 2]
    prompt = GRADE_PROMPT.format(name=vacancy["name"], experience=vacancy.get("experience") or "не указан", text=text)
    schema = {"type": "object", "properties": {"answer": {"type": "string", "enum": GRADES}}, "required": ["answer"]}
    answer = call(prompt, schema)[0].get("answer")
    return answer if answer in GRADES else "middle"


def format_whole(vacancy):
    text = clean(vacancy["name"] + ". " + vacancy["description"])
    t0 = time.time()
    answer, quote, tokens = ask_format(text)
    return answer, quote, tokens, time.time() - t0


def format_chunks(vacancy):
    text = clean(vacancy["name"] + ". " + vacancy["description"])
    t0 = time.time()
    results = [ask_format(part) for part in chunks(text)]
    answers = [r[0] for r in results]
    quotes = [r[1] for r in results if r[0] != "не указано"]
    return combine_formats(answers), answers, quotes, time.time() - t0


def work_format(vacancy, chunking=True):
    if chunking:
        return format_chunks(vacancy)[0]
    return format_whole(vacancy)[0]


def warmup():
    call("Ответь: офис", FORMAT_SCHEMA)
