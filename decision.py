import json
import urllib.request

URL = "http://host.docker.internal:11434/v1/systemone"
MODEL = "d3:2b"

QUESTIONS = {
    "grade": {
        "type": "choice",
        "instructions": "Какой грейд у специалиста, которого ищут в вакансии?",
        "criteria": {
            "junior": "Начинающий специалист, стажёр, опыт не нужен или меньше года",
            "middle": "Самостоятельный специалист с опытом от 1 до 3 лет",
            "senior": "Опытный специалист с опытом от 3 лет, ведущий или старший разработчик",
            "lead": "Руководитель команды или группы разработки, тимлид",
        },
    },
    "work_format": {
        "type": "choice",
        "instructions": "Какой формат работы указан в вакансии?",
        "criteria": {
            "office": "Работа только в офисе или на территории работодателя",
            "hybrid": "Гибридный формат: часть дней в офисе, часть дома",
            "remote": "Полностью удалённая работа из дома",
            "unknown": "Формат работы в тексте не упоминается",
        },
    },
}


def ask(text, questions=QUESTIONS):
    body = json.dumps({"model": MODEL, "state": text, "questions": questions}).encode("utf-8")
    request = urllib.request.Request(URL, data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=300) as response:
        return json.load(response)



FORMATS = {"office": "офис", "hybrid": "гибрид", "remote": "удалённо", "unknown": "не указано"}
CHUNK_SIZE = 1000


def split_text(text, size=CHUNK_SIZE):
    chunks = []
    current = ""
    for word in text.split():
        if current and len(current) + len(word) + 1 > size:
            chunks.append(current)
            current = word
        else:
            current = f"{current} {word}".strip()
    if current:
        chunks.append(current)
    return chunks


def merge_formats(choices):
    for choice in ("hybrid", "remote", "office"):
        if choice in choices:
            return choice
    return "unknown"