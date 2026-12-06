import json
import re

from config import BATCH_PATH
from decision import FORMATS, QUESTIONS, ask

pattern = re.compile(r".{0,60}(?:удал[её]н|гибрид|офис|remote|из дома|дистанц|формат работы).{0,60}", re.IGNORECASE)

with open(BATCH_PATH, encoding="utf-8") as f:
    vacancies = [json.loads(line) for line in f]
longest = sorted(vacancies, key=lambda v: len(v["description"]), reverse=True)[:20]

with open("/work/stream-hw/logs/check_quality.log", "w", encoding="utf-8") as log_file:
    for number, v in enumerate(longest, 1):
        result = ask(v["name"] + "\n" + v["description"], {"work_format": QUESTIONS["work_format"]})
        answer = result["answers"]["work_format"]
        lines = [f"{number:>2}. {v['vacancy_id']}: {FORMATS[answer['choice']]}, "
                 f"уверенность {answer['confidence']:.2f}"]
        found = pattern.findall(v["description"])
        lines += ["    ... " + fragment for fragment in found] or ["    слов о формате нет"]
        text = "\n".join(lines)
        print(text)
        log_file.write(text + "\n")