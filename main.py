import asyncio
import os
import re

import asyncpg
import httpx
from aiogram import Bot, Dispatcher, types
from aiogram.filters import CommandStart

POOL = None
HTTP_CLIENT = None

PROMPT = """Ты — генератор SQL для PostgreSQL. Верни только чистый SQL без пояснений.

Схема данных:
Table videos:
- id TEXT
- creator_id TEXT
- video_created_at TIMESTAMPTZ
- views_count BIGINT
- likes_count BIGINT
- comments_count BIGINT
- reports_count BIGINT
- created_at TIMESTAMPTZ
- updated_at TIMESTAMPTZ

Table video_snapshots:
- id TEXT
- video_id TEXT (FK -> videos.id)
- views_count BIGINT
- likes_count BIGINT
- comments_count BIGINT
- reports_count BIGINT
- delta_views_count BIGINT
- delta_likes_count BIGINT
- delta_comments_count BIGINT
- delta_reports_count BIGINT
- created_at TIMESTAMPTZ
- updated_at TIMESTAMPTZ

Правила:
- Только SELECT
- Используй только COUNT(*) или SUM(...)
- В ответе один столбец
- Никаких комментариев
- Никаких пояснений
- Никаких других команд
- Для количества разных видео используй COUNT(DISTINCT video_id)
- Фильтры по creator_id применяй через JOIN с videos
- Таблица videos не содержит video_id (там id). video_id есть только в video_snapshots
- Игнорируй лишние слова и обращения пользователя
- Если в FROM указан алиас, используй только этот алиас в SELECT/WHERE
- Для "опубликовано/вышло/опубликованные/появилось" используй videos.video_created_at
- Для итоговой статистики используй только таблицу videos, без JOIN с video_snapshots
- Для прироста (выросли/прирост за период) используй только delta_* поля из video_snapshots
- Для периода "за месяц" используй BETWEEN или >=/< по границам месяца
- Не используй DATE(created_at) IN (...) для месячных и недельных агрегатов
- Для "первые N часов после публикации" делай JOIN videos v + video_snapshots vs и фильтр:
- `vs.created_at >= v.video_created_at AND vs.created_at < v.video_created_at + INTERVAL 'N hours'`
- Не подменяй период месяца выборкой отдельных дат (например, только Saturdays).
- Для "по итоговой статистике" и "набрали просмотры/лайки/комментарии" используй финальные поля таблицы videos.
- Для "опубликованные в месяце" фильтруй по videos.video_created_at, а агрегат просмотров/лайков/комментариев бери из videos.

Примеры:
Вопрос: Сколько всего видео есть в системе?
SQL: SELECT COUNT(*) FROM videos;

Вопрос: Сколько видео набрало больше 100000 просмотров?
SQL: SELECT COUNT(*) FROM videos WHERE views_count > 100000;

Вопрос: Сколько видео набрало больше 100 000 просмотров за всё время?
SQL: SELECT COUNT(*) FROM videos WHERE views_count > 100000;

Вопрос: Сколько видео появилось на платформе за май 2025?
SQL: SELECT COUNT(*) FROM videos WHERE video_created_at >= '2025-05-01' AND video_created_at < '2025-06-01';

Вопрос: Какое суммарное количество просмотров набрали все видео, опубликованные в июне 2025 года?
SQL: SELECT SUM(views_count) FROM videos WHERE video_created_at >= '2025-06-01' AND video_created_at < '2025-07-01';

Вопрос: Сколько видео у креатора с id X набрали больше 10000 просмотров по итоговой статистике?
SQL: SELECT COUNT(*) FROM videos WHERE creator_id = 'X' AND views_count > 10000;

Вопрос: Какой суммарный прирост лайков получили все видео за ноябрь 2025 года?
SQL: SELECT SUM(delta_likes_count) FROM video_snapshots WHERE DATE(created_at) BETWEEN '2025-11-01' AND '2025-11-30';

Вопрос: Какой суммарный прирост комментариев получили все видео за первые 3 часа после публикации каждого из них?
SQL: SELECT SUM(vs.delta_comments_count) FROM video_snapshots vs JOIN videos v ON v.id = vs.video_id WHERE vs.created_at >= v.video_created_at AND vs.created_at < v.video_created_at + INTERVAL '3 hours';
"""


def build_dsn() -> str:
    host = os.getenv("DB_HOST", "localhost")
    port = int(os.getenv("DB_PORT", "5432"))
    user = os.getenv("DB_USER", "app")
    password = os.getenv("DB_PASSWORD", "app")
    dbname = os.getenv("DB_NAME", "app")
    return f"postgresql://{user}:{password}@{host}:{port}/{dbname}"


async def create_pool():
    dsn = build_dsn()
    for _ in range(20):
        try:
            return await asyncpg.create_pool(dsn=dsn, min_size=1, max_size=5)
        except Exception:
            await asyncio.sleep(1)
    raise RuntimeError("DB connection failed")


def clean_sql(text: str) -> str:
    raw = text
    sql = text.strip()
    sql = re.sub(r"(?is)^\W*sql\s*:\s*", "", sql).strip()

    if "```" in sql:
        parts = re.split(r"```[a-zA-Z]*", sql, maxsplit=1)
        if len(parts) > 1:
            sql = parts[1].split("```", 1)[0].strip()

    match = re.search(r"(?is)select\b.*", sql)
    if match:
        sql = match.group(0).strip()
    else:
        match = re.search(r"(?is)select\b.*", raw)
        if match:
            sql = match.group(0).strip()

    if ";" in sql:
        sql = sql.split(";", 1)[0].strip() + ";"

    sql = re.sub(r"[\x00-\x1f\x7f-\x9f\u200b\u200c\u200d\uFEFF]", " ", sql)
    sql = re.sub(r"\s+", " ", sql).strip()
    return sql


def normalize_alias_qualifiers(sql: str) -> str:
    has_vs_alias = re.search(r"(?is)\bfrom\s+video_snapshots\s+vs\b|\bjoin\s+video_snapshots\s+vs\b", sql)
    has_v_alias = re.search(r"(?is)\bfrom\s+videos\s+v\b|\bjoin\s+videos\s+v\b", sql)
    if has_vs_alias:
        sql = re.sub(r"(?is)\bvideo_snapshots\.", "vs.", sql)
    if has_v_alias:
        sql = re.sub(r"(?is)\bvideos\.", "v.", sql)
    return sql


def normalize_question(text: str) -> str:
    text = text.replace("\xa0", " ")
    return re.sub(r"(?<=\d)\s+(?=\d)", "", text)


def month_range_from_text(text: str) -> tuple[str, str] | None:
    months = {
        "январь": 1, "января": 1,
        "февраль": 2, "февраля": 2,
        "март": 3, "марта": 3,
        "апрель": 4, "апреля": 4,
        "май": 5, "мая": 5,
        "июнь": 6, "июня": 6,
        "июль": 7, "июля": 7,
        "август": 8, "августа": 8,
        "сентябрь": 9, "сентября": 9,
        "октябрь": 10, "октября": 10,
        "ноябрь": 11, "ноября": 11,
        "декабрь": 12, "декабря": 12,
    }
    m = re.search(
        r"\b(январь|января|февраль|февраля|март|марта|апрель|апреля|май|мая|июнь|июня|июль|июля|август|августа|сентябрь|сентября|октябрь|октября|ноябрь|ноября|декабрь|декабря)\s+(\d{4})\b",
        text.lower(),
    )
    if not m:
        return None
    month = months[m.group(1)]
    year = int(m.group(2))
    if month == 12:
        next_year, next_month = year + 1, 1
    else:
        next_year, next_month = year, month + 1
    start = f"{year:04d}-{month:02d}-01"
    end = f"{next_year:04d}-{next_month:02d}-01"
    return start, end


def try_rule_sql(question: str) -> str | None:
    q = question.lower()

    # Сколько видео появилось/вышло/опубликовано за <месяц> <год>.
    if "сколько" in q and "видео" in q and ("появ" in q or "выш" in q or "опублик" in q):
        month_range = month_range_from_text(q)
        if month_range:
            start, end = month_range
            return (
                "SELECT COUNT(*) FROM videos "
                f"WHERE video_created_at >= '{start}' AND video_created_at < '{end}';"
            )

    return None


def is_safe_sql(sql: str) -> bool:
    sql = re.sub(r"[\x00-\x1f\x7f-\x9f\u200b\u200c\u200d\uFEFF]", " ", sql)
    sql = re.sub(r"\s+", " ", sql).strip()

    if not re.match(r"(?is)^select\b", sql):
        return False
    if "--" in sql or "/*" in sql:
        return False
    if ";" in sql:
        if sql.count(";") > 1:
            return False
        if not sql.rstrip().endswith(";"):
            return False
    if re.search(r"(?is)\b(drop|delete|update|insert|alter|create|truncate|grant|revoke)\b", sql):
        return False
    return True


async def llm_to_sql(question: str) -> str:
    url = os.getenv("LLM_URL", "http://localhost:11434/api/chat")
    model = os.getenv("LLM_MODEL", "local-model")
    api_key = os.getenv("LLM_API_KEY")

    payload = {
        "model": model,
        "temperature": 0,
        "top_p": 1,
        "stream": False,
        "messages": [
            {"role": "system", "content": PROMPT},
            {"role": "user", "content": question},
        ],
        "options": {"temperature": 0, "top_p": 1},
    }
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"

    resp = await HTTP_CLIENT.post(url, json=payload, headers=headers)
    resp.raise_for_status()
    data = resp.json()
    if "choices" in data and data["choices"]:
        content = data["choices"][0]["message"]["content"]
    else:
        content = data["message"]["content"]
    return clean_sql(content)


async def run_query(sql: str) -> int:
    async with POOL.acquire() as conn:
        row = await conn.fetchrow(sql)

    if not row or len(row) != 1:
        return 0
    value = row[0]
    if value is None:
        return 0
    try:
        return int(value)
    except Exception:
        try:
            return int(float(value))
        except Exception:
            return 0


async def on_startup():
    global POOL, HTTP_CLIENT
    POOL = await create_pool()
    HTTP_CLIENT = httpx.AsyncClient(timeout=30)


async def on_shutdown():
    if POOL:
        await POOL.close()
    if HTTP_CLIENT:
        await HTTP_CLIENT.aclose()


dp = Dispatcher()


@dp.message(CommandStart())
async def start(message: types.Message):
    await message.answer("0")


@dp.message()
async def handle(message: types.Message):
    text = (message.text or "").strip()
    if not text:
        await message.answer("0")
        return

    try:
        normalized_text = normalize_question(text)
        sql = await llm_to_sql(normalized_text)
        sql = normalize_alias_qualifiers(sql)

        debug_mode = os.getenv("DEBUG_SQL", "")
        if debug_mode == "1":
            await message.answer(sql or "0")
            return

        if not is_safe_sql(sql):
            fallback_sql = try_rule_sql(normalized_text)
            if fallback_sql and is_safe_sql(fallback_sql):
                sql = fallback_sql
            else:
                if debug_mode == "2":
                    await message.answer(f"UNSAFE_SQL:\n{sql or '0'}")
                else:
                    await message.answer("0")
                return

        try:
            result = await run_query(sql)
        except Exception:
            fallback_sql = try_rule_sql(normalized_text)
            if fallback_sql and is_safe_sql(fallback_sql):
                sql = fallback_sql
                result = await run_query(sql)
            else:
                raise

        if debug_mode == "2":
            await message.answer(f"SQL:\n{sql}\nRESULT:\n{result}")
        else:
            await message.answer(str(result))
    except Exception as e:
        if os.getenv("DEBUG_SQL") == "2":
            await message.answer(f"ERROR:\n{type(e).__name__}: {e}")
        else:
            await message.answer("0")


async def main():
    token = os.getenv("BOT_TOKEN", "")
    if not token:
        raise RuntimeError("BOT_TOKEN не указан")

    bot = Bot(token=token)
    dp.startup.register(on_startup)
    dp.shutdown.register(on_shutdown)
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
