import json
import os
from datetime import datetime, timedelta, timezone

from jsonschema import validate

BASE = "/work/stream-hw"
BOOTSTRAP = "stream-kafka:9092"
VACANCIES_TOPIC = "vacancies"
ANSWERS_TOPIC = "answers"
DECISION_GROUP = "decision-service"
SINK_GROUP = "iceberg-sink"
TABLE = "stream.vacancy_answers"

MOSCOW = timezone(timedelta(hours=3))


def now_iso():
    return datetime.now(MOSCOW).strftime("%Y-%m-%dT%H:%M:%S")


def make_logger(name):
    os.makedirs(f"{BASE}/logs", exist_ok=True)
    log_file = open(f"{BASE}/logs/{name}.log", "a", encoding="utf-8")

    def log(message):
        line = f"{now_iso()} {message}"
        print(line, flush=True)
        log_file.write(line + "\n")
        log_file.flush()

    return log


def load_schema(name):
    with open(f"{BASE}/schemas/{name}.schema.json", encoding="utf-8") as f:
        schema = json.load(f)
    return lambda message: validate(message, schema)


def encode(message):
    return json.dumps(message, ensure_ascii=False).encode("utf-8")


def decode(data):
    return json.loads(data.decode("utf-8"))
