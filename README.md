# Потоковая обработка больших данных

Практическая работа № 7 по дисциплине «Инженерия данных».

Выполнила: Андреева Наталия Леонидовна, группа J3310.

Вариант 1: программист, разработчик на 1С. Kafka, decision model d3:2b (Ollama), запись ответов в таблицу Apache Iceberg. Данные из слоя silver работы № 6 (репозиторий iceberg-hw).

## Файлы

- config.py, prepare_batch.py: отбор 150 вакансий из silver, результат data/vacancies_150.jsonl
- schemas/: JSON Schema сообщений vacancy и answer
- common.py: общие настройки, журнал, проверка по схеме
- producer.py: отправка вакансий в топик vacancies
- decision_service.py: сервис модели, группа decision-service
- sink.py: запись ответов в stream.vacancy_answers, группа iceberg-sink
- lag.py: журнал лага и числа строк в Iceberg
- decision.py, probe.py, check_long.py, check_quality.py: эксперименты с моделью
- check_table.py: проверка потерь и дубликатов, выгрузка answers.csv
- logs/: журналы запусков
- `инж_данных_отчет_дз7.pdf` — отчёт
- answers.csv: ответы модели по 150 вакансиям

## Запуск

Сеть и контейнеры:

    docker network create iceberg-net
    docker run -d --name stream-kafka --network iceberg-net -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@stream-kafka:9093 -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://stream-kafka:9092 -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk -e "KAFKA_HEAP_OPTS=-Xms256m -Xmx512m" confluentinc/cp-kafka:7.6.1
    docker run -d --name iceberg-hw --network iceberg-net --add-host=host.docker.internal:host-gateway -p 8888:8888 -v D:\iceberg-hw:/work iceberg-hw
    docker exec iceberg-hw pip install kafka-python==3.0.13 jsonschema
    docker exec stream-kafka kafka-topics --bootstrap-server stream-kafka:9092 --create --topic vacancies --partitions 1 --replication-factor 1
    docker exec stream-kafka kafka-topics --bootstrap-server stream-kafka:9092 --create --topic answers --partitions 1 --replication-factor 1
    ollama pull d3:2b

Конвейер (каждая команда в своём окне PowerShell):

    docker exec -w /work/stream-hw iceberg-hw python prepare_batch.py
    docker exec -w /work/stream-hw iceberg-hw python producer.py
    docker exec -w /work/stream-hw iceberg-hw python sink.py
    docker exec -w /work/stream-hw iceberg-hw python lag.py
    docker exec -w /work/stream-hw iceberg-hw python decision_service.py

Тест остановки:

    docker exec iceberg-hw pkill -9 -f decision_service.py
    docker exec stream-kafka kafka-consumer-groups --bootstrap-server stream-kafka:9092 --describe --group decision-service

Проверка:

    docker exec -w /work/stream-hw iceberg-hw python check_table.py
    docker exec stream-kafka kafka-consumer-groups --bootstrap-server stream-kafka:9092 --describe --group iceberg-sink

## Результаты

- 150 вакансий, 150 ответов, 150 строк в таблице, дубликатов и пропусков нет
- скорость около 80 вакансий в минуту, лаг 150 → 0
- после остановки на 73 вакансиях сервис продолжил с сохранённого смещения