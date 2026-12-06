import time

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

from common import (ANSWERS_TOPIC, BOOTSTRAP, DECISION_GROUP, VACANCIES_TOPIC, decode, encode,
                    load_schema, make_logger, now_iso)
from decision import FORMATS, MODEL, ask

log = make_logger("decision_service")
check_vacancy = load_schema("vacancy")
check_answer = load_schema("answer")

log("Запуск сервиса, прогрев модели")
ask("Прогрев модели")

consumer = KafkaConsumer(
    VACANCIES_TOPIC,
    bootstrap_servers=BOOTSTRAP,
    group_id=DECISION_GROUP,
    enable_auto_commit=False,
    auto_offset_reset="earliest",
    max_poll_records=1,
    consumer_timeout_ms=90000,
    value_deserializer=decode,
)
producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all", value_serializer=encode)

committed = consumer.committed(TopicPartition(VACANCIES_TOPIC, 0))
log(f"Группа {DECISION_GROUP}, сохранённое смещение при запуске: {committed or 0}")

count = 0
started = None
for message in consumer:
    if started is None:
        started = time.time()
    vacancy = message.value
    check_vacancy(vacancy)
    begin = time.time()
    result = ask(vacancy["name"] + "\n" + vacancy["description"])["answers"]
    answer = {
        "vacancy_id": vacancy["vacancy_id"],
        "grade": result["grade"]["choice"],
        "work_format": FORMATS[result["work_format"]["choice"]],
        "model": MODEL,
        "answered_at": now_iso(),
    }
    check_answer(answer)
    producer.send(ANSWERS_TOPIC, answer).get(timeout=30)
    consumer.commit()
    count += 1
    speed = count / (time.time() - started) * 60
    log(f"смещение {message.offset}, вакансия {answer['vacancy_id']}: {answer['grade']}, "
        f"{answer['work_format']}, {time.time() - begin:.2f} с, за запуск {count}, "
        f"скорость {speed:.1f} вакансий/мин")

consumer.close()
producer.close()
log(f"Новых сообщений нет, сервис остановлен, за запуск обработано: {count}")
