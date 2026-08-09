import aiosqlite
from app.config import settings

async def init_db():
    async with aiosqlite.connect(settings.SQLITE_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS conversations (
                request_id TEXT PRIMARY KEY,
                prompt TEXT NOT NULL,
                model TEXT NOT NULL,
                response TEXT,
                status TEXT DEFAULT 'pending',
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await db.commit()

async def get_conversation(request_id: str):
    async with aiosqlite.connect(settings.SQLITE_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            "SELECT * FROM conversations WHERE request_id = ?", (request_id,)
        )
        row = await cursor.fetchone()
        return dict(row) if row else None