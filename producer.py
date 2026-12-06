import json
import sys

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

from common import BOOTSTRAP, VACANCIES_TOPIC, encode, load_schema, make_logger, now_iso
from config import BATCH_PATH

log = make_logger("producer")
check = load_schema("vacancy")

reader = KafkaConsumer(bootstrap_servers=BOOTSTRAP)
partition = TopicPartition(VACANCIES_TOPIC, 0)
already = reader.end_offsets([partition])[partition]
reader.close()
if already:
    log(f"В топике {VACANCIES_TOPIC} уже есть сообщения: {already}. Повторная отправка отменена")
    sys.exit(1)

producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all", value_serializer=encode)

with open(BATCH_PATH, encoding="utf-8") as f:
    vacancies = [json.loads(line) for line in f]

log(f"Начало отправки, вакансий: {len(vacancies)}")
for number, vacancy in enumerate(vacancies, 1):
    message = {
        "vacancy_id": vacancy["vacancy_id"],
        "name": vacancy["name"],
        "description": vacancy["description"],
        "sent_at": now_iso(),
    }
    check(message)
    meta = producer.send(VACANCIES_TOPIC, message).get(timeout=30)
    log(f"{number}: вакансия {message['vacancy_id']} отправлена, смещение {meta.offset}")

producer.flush()
producer.close()
log("Отправка завершена")
