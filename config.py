import logging
import os
import sys
from datetime import datetime
from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog

ROOT = Path(__file__).resolve().parent
HW6 = Path(os.environ.get("HW6_DIR", ROOT.parent / "iceberg-hw"))
CATALOG_DB = HW6 / "catalog" / "catalog.db"
DATA = ROOT / "data"
LOGS = ROOT / "logs"
RESULTS = ROOT / "results"
BATCH = DATA / "batch.jsonl"

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://localhost:9000")
S3_KEY = os.environ.get("S3_KEY", "rustfsadmin")
S3_SECRET = os.environ.get("S3_SECRET", "rustfsadmin")

BOOTSTRAP = os.environ.get("KAFKA", "localhost:9092")
TOPIC_VACANCIES = "vacancies"
TOPIC_ANSWERS = "answers"
GROUP_DECISION = "decision-service"
GROUP_SINK = "iceberg-sink"

OLLAMA = os.environ.get("OLLAMA", "http://localhost:11434")
MODEL = os.environ.get("MODEL", "qwen2.5:3b")
NUM_CTX = int(os.environ.get("NUM_CTX", "4096"))
CHUNKING = os.environ.get("CHUNKING", "0") == "1"
CHUNK_SIZE = int(os.environ.get("CHUNK_SIZE", "1200"))
CHUNK_OVERLAP = int(os.environ.get("CHUNK_OVERLAP", "150"))
SLEEP = float(os.environ.get("SLEEP", "0"))

ANSWERS_TABLE = "stream.answers"
ANSWER_COLUMNS = ["vacancy_id", "grade", "work_format", "model", "answered_at"]
GRADES = ["junior", "middle", "senior", "lead"]
FORMATS = ["офис", "гибрид", "удалённо", "не указано"]


def now_iso():
    return datetime.now().isoformat(timespec="seconds")


def catalog():
    return SqlCatalog(
        "lake",
        **{
            "uri": f"sqlite:///{CATALOG_DB}?timeout=30",
            "warehouse": "s3://warehouse/",
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
            "s3.endpoint": S3_ENDPOINT,
            "s3.access-key-id": S3_KEY,
            "s3.secret-access-key": S3_SECRET,
            "s3.region": "us-east-1",
        },
    )


def logger(name):
    LOGS.mkdir(exist_ok=True)
    log = logging.getLogger(name)
    log.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(name)s %(levelname)s %(message)s")
    for handler in (logging.StreamHandler(sys.stdout), logging.FileHandler(LOGS / f"{name}.log", encoding="utf-8")):
        handler.setFormatter(fmt)
        log.addHandler(handler)
    return log
