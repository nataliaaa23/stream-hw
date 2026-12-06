import json

from config import BATCH_PATH, BATCH_SIZE, load_catalog

catalog = load_catalog()
silver = catalog.load_table("silver.vacancies").scan(
    selected_fields=("source", "vacancy_id", "name", "published_date")
).to_arrow().to_pylist()
keys = {(r["source"], r["vacancy_id"]) for r in silver}

descriptions = {}
reader = catalog.load_table("bronze.vacancies").scan(
    selected_fields=("source", "vacancy_id", "description")
).to_arrow_batch_reader()
for part in reader:
    for row in part.to_pylist():
        key = (row["source"], row["vacancy_id"])
        if key in keys and row["description"] and row["description"].strip():
            descriptions[key] = row["description"]

valid = [r for r in silver if r["vacancy_id"] and r["vacancy_id"].isdigit()]
valid.sort(key=lambda r: (r["published_date"], int(r["vacancy_id"])), reverse=True)

batch = []
seen_texts = set()
seen_ids = set()
no_text = same_text = same_id = 0
for r in valid:
    text = descriptions.get((r["source"], r["vacancy_id"]))
    vacancy_id = int(r["vacancy_id"])
    if text is None:
        no_text += 1
    elif text in seen_texts:
        same_text += 1
    elif vacancy_id in seen_ids:
        same_id += 1
    else:
        seen_texts.add(text)
        seen_ids.add(vacancy_id)
        batch.append({
            "vacancy_id": vacancy_id,
            "name": r["name"],
            "description": text,
            "published_date": r["published_date"].isoformat(),
        })
        if len(batch) == BATCH_SIZE:
            break

with open(BATCH_PATH, "w", encoding="utf-8") as f:
    for item in batch:
        f.write(json.dumps(item, ensure_ascii=False) + "\n")

lengths = sorted(len(item["description"]) for item in batch)
print("Вакансий в silver:", len(silver))
print("Из них с нечисловым номером:", len(silver) - len(valid))
print("Пропущено без описания:", no_text)
print("Пропущено с повторным описанием:", same_text)
print("Пропущено с повторным номером:", same_id)
print("Отобрано:", len(batch))
print("Уникальных номеров:", len(seen_ids), "уникальных описаний:", len(seen_texts))
print("Длина описания, символов: мин", lengths[0], "медиана", lengths[len(lengths) // 2], "макс", lengths[-1])
print("Первые и последние вакансии:")
for item in batch[:3] + batch[-3:]:
    print(item["published_date"], item["vacancy_id"], item["name"])
print("Начало первого описания:", batch[0]["description"][:300])