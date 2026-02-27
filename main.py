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
- Таблица videos не содержит video_id (там id). video_id есть только в video_snapshots.
- Игнорируй лишние слова и обращения пользователя, они не влияют на запрос
- Если в FROM указан алиас, используй только этот алиас в SELECT/WHERE
- Для "опубликовано/вышло/опубликованные" используй videos.video_created_at
- Для итоговых просмотров видео используй videos.views_count (не snapshots)

Примеры:
Вопрос: Сколько всего видео есть в системе?
SQL: SELECT COUNT(*) FROM videos;

Вопрос: Сколько видео набрало больше 100000 просмотров?
SQL: SELECT COUNT(*) FROM videos WHERE views_count > 100000;

Вопрос: На сколько просмотров выросли все видео 28 ноября 2025?
SQL: SELECT SUM(delta_views_count) FROM video_snapshots WHERE DATE(created_at) = '2025-11-28';

Вопрос: На сколько просмотров выросли все видео креатора с id X 28 ноября 2025?
SQL: SELECT SUM(vs.delta_views_count) FROM video_snapshots vs JOIN videos v ON v.id = vs.video_id WHERE v.creator_id = 'X' AND DATE(vs.created_at) = '2025-11-28';

Вопрос: Сколько разных видео получали новые просмотры 27 ноября 2025?
SQL: SELECT COUNT(DISTINCT video_id) FROM video_snapshots WHERE DATE(created_at) = '2025-11-27' AND delta_views_count > 0;

Вопрос: Сколько видео у креатора с id X вышло с 1 ноября 2025 по 5 ноября 2025 включительно?
SQL: SELECT COUNT(*) FROM videos WHERE creator_id = 'X' AND DATE(video_created_at) BETWEEN '2025-11-01' AND '2025-11-05';

Вопрос: Сколько видео у креатора с id X вышло?
SQL: SELECT COUNT(*) FROM videos WHERE creator_id = 'X';

Вопрос: На сколько лайков выросли видео креатора с id X 28 ноября 2025?
SQL: SELECT SUM(vs.delta_likes_count) FROM video_snapshots vs JOIN videos v ON v.id = vs.video_id WHERE v.creator_id = 'X' AND DATE(vs.created_at) = '2025-11-28';

Вопрос: Сколько видео набрало больше 0 комментариев?
SQL: SELECT COUNT(*) FROM videos WHERE comments_count > 0;

Вопрос: Сколько видео получили хотя бы 1 жалобу 30 ноября 2025?
SQL: SELECT COUNT(DISTINCT video_id) FROM video_snapshots WHERE DATE(created_at) = '2025-11-30' AND delta_reports_count > 0;

Вопрос: Сколько видео у креатора с id X получили новые просмотры 27 ноября 2025?
SQL: SELECT COUNT(DISTINCT vs.video_id) FROM video_snapshots vs JOIN videos v ON v.id = vs.video_id WHERE v.creator_id = 'X' AND DATE(vs.created_at) = '2025-11-27' AND vs.delta_views_count > 0;

Вопрос: Какое суммарное количество просмотров набрали все видео, опубликованные в июне 2025 года?
SQL: SELECT SUM(views_count) FROM videos WHERE DATE(video_created_at) BETWEEN '2025-06-01' AND '2025-06-30';
"""


def build_dsn():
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
    sql = text.strip()

    # удаляем префикс "SQL:" до остальных шагов очистки
    sql = re.sub(r"(?is)^sql\\s*:\\s*", "", sql).strip()

    # если есть fenced-блок берем содержимое первого блока
    if "```" in sql:
        parts = re.split(r"```[a-zA-Z]*", sql, maxsplit=1)
        if len(parts) > 1:
            after = parts[1]
            sql = after.split("```", 1)[0].strip()

    # если модель вернула лишний текст извлекаем первый SELECT
    m = re.search(r"(?is)select\\b.*", sql)
    if m:
        sql = m.group(0).strip()

    # если несколько запросов оставляем только первый
    if ";" in sql:
        sql = sql.split(";", 1)[0].strip() + ";"

    return sql


def normalize_alias_qualifiers(sql: str) -> str:
    has_vs_alias = re.search(r"(?is)\bfrom\s+video_snapshots\s+vs\b|\bjoin\s+video_snapshots\s+vs\b", sql)
    has_v_alias = re.search(r"(?is)\bfrom\s+videos\s+v\b|\bjoin\s+videos\s+v\b", sql)
    if has_vs_alias:
        sql = re.sub(r"(?is)\bvideo_snapshots\.", "vs.", sql)
    if has_v_alias:
        sql = re.sub(r"(?is)\bvideos\.", "v.", sql)
    return sql


def is_safe_sql(sql: str) -> bool:
    if not re.match(r"(?is)^select\b", sql.strip()):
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
        sql = await llm_to_sql(text)
        sql = normalize_alias_qualifiers(sql)
        debug_mode = os.getenv("DEBUG_SQL", "")
        if debug_mode == "1":
            await message.answer(sql or "0")
            return

        if not is_safe_sql(sql):
            if debug_mode == "2":
                await message.answer(f"UNSAFE_SQL:\n{sql or '0'}")
            else:
                await message.answer("0")
            return

        result = await run_query(sql)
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
