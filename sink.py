import pyarrow as pa
from kafka import KafkaConsumer

from common import ANSWERS_TOPIC, BOOTSTRAP, SINK_GROUP, TABLE, decode, load_schema, make_logger
from config import BATCH_SIZE, load_catalog

log = make_logger("sink")
check = load_schema("answer")

schema = pa.schema([
    ("vacancy_id", pa.int64()),
    ("grade", pa.string()),
    ("work_format", pa.string()),
    ("model", pa.string()),
    ("answered_at", pa.string()),
])

catalog = load_catalog()
catalog.create_namespace_if_not_exists(TABLE.split(".")[0])
table = catalog.create_table_if_not_exists(TABLE, schema=schema)
written = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())

consumer = KafkaConsumer(
    ANSWERS_TOPIC,
    bootstrap_servers=BOOTSTRAP,
    group_id=SINK_GROUP,
    enable_auto_commit=False,
    auto_offset_reset="earliest",
    value_deserializer=decode,
)
log(f"Запуск приёмника, строк в {TABLE}: {len(written)}")

while len(written) < BATCH_SIZE:
    records = consumer.poll(timeout_ms=3000, max_records=10)
    if not records:
        continue
    rows = []
    for messages in records.values():
        for message in messages:
            answer = message.value
            check(answer)
            if answer["vacancy_id"] in written:
                log(f"Повтор вакансии {answer['vacancy_id']} пропущен, смещение {message.offset}")
                continue
            written.add(answer["vacancy_id"])
            rows.append(answer)
    if rows:
        table.append(pa.Table.from_pylist(rows, schema=schema))
        log(f"Записано в Iceberg: {len(rows)}, всего строк: {len(written)}")
    consumer.commit()

consumer.close()
log("Все ответы записаны, приёмник остановлен")
