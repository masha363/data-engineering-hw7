# ДЗ 7 «Инженерия данных»: потоковая обработка вакансий (Kafka + LLM + Iceberg)

**Вариант 10 — Аналитики.** Голубева Мария Сергеевна, J3313.

```
silver (ДЗ 6) ──prepare.py──► data/batch.jsonl ──producer.py──► Kafka: vacancies
                                                                     │  группа decision-service
                                                                     ▼
                                    Ollama (qwen2.5:3b) ◄── decision_service.py
                                                                     │
                                                                     ▼
                     lake.stream.answers (Iceberg) ◄──sink.py── Kafka: answers
                                                     группа iceberg-sink
```

Таблица ответов `lake.stream.answers` создаётся в том же каталоге, что и таблицы ДЗ 6 (`../iceberg-hw/catalog/catalog.db`, данные в RustFS, бакет `warehouse`).

## Файлы

| файл | что делает |
|---|---|
| `docker-compose.yml` | Kafka 3.9 (KRaft) в одном контейнере |
| `create_topics.sh` | топики `vacancies` и `answers`, 1 партиция, сообщения не удаляются (`retention.ms=-1`) |
| `schemas/` | JSON-схемы сообщений обоих топиков |
| `prepare.py` | этап 1: 150 вакансий из silver (новые → старые, дедупликация по описанию) |
| `long_check.py` | проверка модели на 20 самых длинных вакансиях: формат по целому тексту и по чанкам |
| `producer.py` | сервис 1: отправляет вакансии в `vacancies` |
| `decision_service.py` | сервис 2: читает `vacancies`, спрашивает модель, пишет в `answers` |
| `sink.py` | сервис 3: читает `answers`, дописывает в Iceberg |
| `monitor.py` | лаг и скорость раз в 10 с → `logs/monitor.csv` |
| `lag.sh` | `kafka-consumer-groups.sh --describe` раз в 30 с → `logs/lag.log` |
| `verify.py` | этап 5: потери, дубли, скорость, выгрузка `results/answers.csv` |
| `run_all.sh` | весь поток одной командой: сервисы, отправка, `kill -9` после 75-й вакансии, перезапуск через 2 минуты, проверка |
| `logs/` | журналы запусков |
| `results/` | ответы модели (`answers.csv`), лаг по времени (`lag.csv`), итоги проверок |
| `report.pdf` | отчёт |

## Запуск

```bash
cd ~/rustfs-lab/iceberg-hw && docker compose up -d
cd ~/rustfs-lab/stream-hw && docker compose up -d && ./create_topics.sh

brew install ollama && brew services start ollama
ollama pull qwen2.5:3b

python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python prepare.py
python long_check.py
```

Весь поток с тестом на остановку одной командой: `./run_all.sh` (так и запускался итоговый прогон). Или вручную, пять вкладок терминала (в каждой `source .venv/bin/activate`):

```bash
python sink.py
python monitor.py
./lag.sh
python decision_service.py
python producer.py
```

Тест на отказоустойчивость: когда в логе сервиса модели будет `offset=74`, во вкладке с ним `Ctrl+C` (или `kill -9 <pid>`), подождать 2 минуты, снова `python decision_service.py`. В логе после перезапуска должна быть строка `сохранённый offset группы: 75`, и первым обработается `offset=75`.

Когда `LAG` станет 0, а в Iceberg 150 строк:

```bash
python verify.py
```

Kafka останавливать `docker compose stop` (а не `down`), иначе топики пропадут.
