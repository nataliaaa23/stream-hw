import time

from kafka import KafkaConsumer, TopicPartition

from common import BOOTSTRAP, DECISION_GROUP, TABLE, VACANCIES_TOPIC, make_logger
from config import BATCH_SIZE, load_catalog

log = make_logger("lag")
catalog = load_catalog()
consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP, group_id=DECISION_GROUP, enable_auto_commit=False)
partition = TopicPartition(VACANCIES_TOPIC, 0)

while True:
    total = consumer.end_offsets([partition])[partition]
    done = consumer.committed(partition) or 0
    rows = 0
    if catalog.table_exists(TABLE):
        rows = catalog.load_table(TABLE).scan(selected_fields=("vacancy_id",)).to_arrow().num_rows
    log(f"в топике {total}, прочитано сервисом {done}, лаг группы {total - done}, "
        f"в Iceberg {rows}, не дошло до Iceberg {total - rows}")
    if rows >= BATCH_SIZE:
        break
    time.sleep(5)

consumer.close()
