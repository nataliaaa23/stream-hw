import json
import time

from config import BATCH_PATH
from decision import ask

with open(BATCH_PATH, encoding="utf-8") as f:
    first = json.loads(f.readline())

samples = [
    "Требуется стажёр-программист 1С без опыта. Работа полностью удалённая.",
    first["name"] + "\n" + first["description"],
]
for text in samples:
    started = time.time()
    result = ask(text)
    print("Текст:", text[:100])
    print(json.dumps(result, ensure_ascii=False, indent=2))
    print("Время, с:", round(time.time() - started, 2))