from pyiceberg.catalog.sql import SqlCatalog

BATCH_PATH = "/work/stream-hw/data/vacancies_150.jsonl"
BATCH_SIZE = 150


def load_catalog():
    return SqlCatalog(
        "lake",
        **{
            "uri": "sqlite:////work/catalog/catalog.db",
            "warehouse": "s3://lakehouse/warehouse",
            "s3.endpoint": "http://rustfs-iceberg:9000",
            "s3.access-key-id": "rustfsadmin",
            "s3.secret-access-key": "rustfsadmin",
            "s3.region": "us-east-1",
        },
    )