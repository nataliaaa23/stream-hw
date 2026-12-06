import json
import os
import re
import time

from config import BATCH_PATH
from decision import CHUNK_SIZE, FORMATS, MODEL, QUESTIONS, ask, merge_formats, split_text

os.makedirs("/work/stream-hw/logs", exist_ok=True)
log_file = open("/work/stream-hw/logs/check_long.log", "w", encoding="utf-8")


def log(line=""):
    print(line, flush=True)
    log_file.write(line + "\n")


question = {"work_format": QUESTIONS["work_format"]}


def ask_format(text):
    result = ask(text, question)
    answer = result["answers"]["work_format"]
    return answer["choice"], result["usage"]["input_tokens"]


with open(BATCH_PATH, encoding="utf-8") as f:
    vacancies = [json.loads(line) for line in f]
longest = sorted(vacancies, key=lambda v: len(v["description"]), reverse=True)[:20]

ask_format("Прогрев модели")
log(f"Модель: {MODEL}, размер части: {CHUNK_SIZE} символов, вакансий: {len(longest)}")

changed = []
time_whole = time_chunks = 0
max_tokens = 0
for number, v in enumerate(longest, 1):
    started = time.perf_counter()
    whole, tokens = ask_format(v["name"] + "\n" + v["description"])
    spent_whole = time.perf_counter() - started
    max_tokens = max(max_tokens, tokens)

    started = time.perf_counter()
    parts = [ask_format(v["name"] + "\n" + chunk)[0] for chunk in split_text(v["description"])]
    merged = merge_formats(parts)
    spent_chunks = time.perf_counter() - started

    time_whole += spent_whole
    time_chunks += spent_chunks
    if whole != merged:
        changed.append((v, whole, merged))
    log(f"{number:>2}. {v['vacancy_id']} длина {len(v['description'])}: целиком {FORMATS[whole]} "
        f"({spent_whole:.2f} с), по частям {FORMATS[merged]} ({spent_chunks:.2f} с), "
        f"части: {', '.join(FORMATS[p] for p in parts)}")

log()
log(f"Ответ изменился в {len(changed)} вакансиях из {len(longest)}")
log(f"Среднее время по целому тексту: {time_whole / len(longest):.2f} с")
log(f"Среднее время по частям: {time_chunks / len(longest):.2f} с")
log(f"Время выросло в {time_chunks / time_whole:.2f} раза")
log(f"Максимум токенов в запросе по целому тексту: {max_tokens}")

pattern = re.compile(r".{0,80}(?:удал[её]н|гибрид|офис|remote|из дома|дистанц).{0,80}", re.IGNORECASE)
for v, whole, merged in changed:
    log()
    log(f"{v['vacancy_id']} {v['name']}: было {FORMATS[whole]}, стало {FORMATS[merged]}")
    found = pattern.findall(v["description"])
    if not found:
        log("  слов о формате в тексте не найдено")
    for fragment in found:
        log("  ... " + fragment)