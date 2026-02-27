import asyncio
import json
import os
from datetime import datetime

import asyncpg


def build_dsn():
    host = os.getenv("DB_HOST", "localhost")
    port = int(os.getenv("DB_PORT", "5432"))
    user = os.getenv("DB_USER", "app")
    password = os.getenv("DB_PASSWORD", "app")
    dbname = os.getenv("DB_NAME", "app")
    return f"postgresql://{user}:{password}@{host}:{port}/{dbname}"


async def connect_with_retry():
    dsn = build_dsn()
    for _ in range(20):
        try:
            return await asyncpg.connect(dsn=dsn)
        except Exception:
            await asyncio.sleep(1)
    raise RuntimeError("DB connection failed")


async def main():
    data_path = os.getenv("DATA_PATH", "videos.json")

    with open(data_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    videos = data.get("videos", [])

    conn = await connect_with_retry()

    await conn.execute(
        """
        CREATE TABLE IF NOT EXISTS videos (
            id TEXT PRIMARY KEY,
            creator_id TEXT NOT NULL,
            video_created_at TIMESTAMPTZ NOT NULL,
            views_count BIGINT NOT NULL,
            likes_count BIGINT NOT NULL,
            comments_count BIGINT NOT NULL,
            reports_count BIGINT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
        );
        """
    )

    await conn.execute(
        """
        CREATE TABLE IF NOT EXISTS video_snapshots (
            id TEXT PRIMARY KEY,
            video_id TEXT NOT NULL REFERENCES videos(id) ON DELETE CASCADE,
            views_count BIGINT NOT NULL,
            likes_count BIGINT NOT NULL,
            comments_count BIGINT NOT NULL,
            reports_count BIGINT NOT NULL,
            delta_views_count BIGINT NOT NULL,
            delta_likes_count BIGINT NOT NULL,
            delta_comments_count BIGINT NOT NULL,
            delta_reports_count BIGINT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
        );
        """
    )

    await conn.execute("CREATE INDEX IF NOT EXISTS idx_snapshots_video_id ON video_snapshots(video_id);")
    await conn.execute("CREATE INDEX IF NOT EXISTS idx_snapshots_created_at ON video_snapshots(created_at);")

    if os.getenv("CLEAR_DB", "1") == "1":
        await conn.execute("TRUNCATE TABLE video_snapshots, videos;")

    video_rows = []
    snapshot_rows = []

    def parse_ts(value: str) -> datetime:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))

    for v in videos:
        video_rows.append(
            (
                v["id"],
                v["creator_id"],
                parse_ts(v["video_created_at"]),
                v["views_count"],
                v["likes_count"],
                v["comments_count"],
                v["reports_count"],
                parse_ts(v["created_at"]),
                parse_ts(v["updated_at"]),
            )
        )

        for s in v.get("snapshots", []):
            snapshot_rows.append(
                (
                    s["id"],
                    s["video_id"],
                    s["views_count"],
                    s["likes_count"],
                    s["comments_count"],
                    s["reports_count"],
                    s["delta_views_count"],
                    s["delta_likes_count"],
                    s["delta_comments_count"],
                    s["delta_reports_count"],
                    parse_ts(s["created_at"]),
                    parse_ts(s["updated_at"]),
                )
            )

    await conn.executemany(
        """
        INSERT INTO videos (
            id, creator_id, video_created_at, views_count, likes_count,
            comments_count, reports_count, created_at, updated_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
        """,
        video_rows,
    )

    chunk_size = 1000
    for i in range(0, len(snapshot_rows), chunk_size):
        chunk = snapshot_rows[i : i + chunk_size]
        await conn.executemany(
            """
            INSERT INTO video_snapshots (
                id, video_id, views_count, likes_count, comments_count, reports_count,
                delta_views_count, delta_likes_count, delta_comments_count, delta_reports_count,
                created_at, updated_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
            """,
            chunk,
        )

    await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
