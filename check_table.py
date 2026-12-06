import csv
import json

from kafka import KafkaConsumer, TopicPartition

from common import ANSWERS_TOPIC, BASE, BOOTSTRAP, TABLE, VACANCIES_TOPIC, make_logger
from config import BATCH_PATH, load_catalog

log = make_logger("check_table")
columns = ["vacancy_id", "grade", "work_format", "model", "answered_at"]

with open(BATCH_PATH, encoding="utf-8") as f:
    sent = {json.loads(line)["vacancy_id"] for line in f}

table = load_catalog().load_table(TABLE)
rows = table.scan().to_arrow().to_pylist()
ids = [row["vacancy_id"] for row in rows]

consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP)
for topic in (VACANCIES_TOPIC, ANSWERS_TOPIC):
    partition = TopicPartition(topic, 0)
    log(f"Сообщений в топике {topic}: {consumer.end_offsets([partition])[partition]}")
consumer.close()

log(f"Таблица {TABLE}, колонки: {', '.join(table.schema().column_names)}")
log(f"Отправлено вакансий: {len(sent)}")
log(f"Строк в таблице: {len(rows)}")
log(f"Уникальных vacancy_id: {len(set(ids))}")
log(f"Дубликатов: {len(ids) - len(set(ids))}")
log(f"Пропущено вакансий: {len(sent - set(ids))}")
log(f"Лишних вакансий: {len(set(ids) - sent)}")
log(f"Снапшотов таблицы: {len(table.metadata.snapshots)}")

for column in ("grade", "work_format"):
    counts = {}
    for row in rows:
        counts[row[column]] = counts.get(row[column], 0) + 1
    log(f"{column}: " + ", ".join(f"{k} {v}" for k, v in sorted(counts.items(), key=lambda x: -x[1])))

with open(f"{BASE}/answers.csv", "w", encoding="utf-8", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=columns)
    writer.writeheader()
    writer.writerows(sorted(rows, key=lambda row: (row["answered_at"], -row["vacancy_id"])))
log(f"Ответы выгружены в answers.csv, строк: {len(rows)}")